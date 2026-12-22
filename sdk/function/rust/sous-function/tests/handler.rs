//! #[handler] in a crate of its own, as a function writes it: the function
//! stays callable, and the code the attribute adds answers the request.

use serde::Deserialize;
use serde_json::{Value, json};
use sous_function::__private::Outcome;
use sous_function::{Context, CsError, HttpResponse, Response, handler};

#[derive(Deserialize)]
struct Order {
    id: String,
    amount: u32,
}

#[handler]
fn charge(order: Order, ctx: Context) -> Result<HttpResponse, CsError> {
    if order.amount == 0 {
        return Err(CsError::new("AMOUNT_ZERO", "nothing to charge").with_retryable(false));
    }
    Ok(HttpResponse::new(201)
        .header("x-activation", ctx.activation_id)
        .body(order.id))
}

fn request(event: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"event": event, "ctx": {"activation_id": "act-9", "trigger": {"type": "api", "source": {}}}}))
        .expect("JSON")
}

#[test]
fn the_function_stays_as_it_is_written() {
    let order = Order {
        id: "o-1".into(),
        amount: 3,
    };
    assert_eq!(
        charge(order, Context::default()).expect("charged").status(),
        201
    );
}

#[test]
fn the_handler_answers_the_request() {
    assert_eq!(
        __sous_function_dispatch(&request(json!({"id": "o-1", "amount": 3}))),
        Outcome::Answer(
            br#"{"statusCode":201,"headers":{"x-activation":"act-9"},"body":"o-1"}"#.to_vec()
        )
    );
}

#[test]
fn the_handler_fails_with_its_code() {
    let Outcome::Fail(error) =
        __sous_function_dispatch(&request(json!({"id": "o-1", "amount": 0})))
    else {
        panic!("a charge of nothing succeeded");
    };
    assert_eq!(
        (error.code(), error.retryable()),
        ("AMOUNT_ZERO", Some(false))
    );
}

#[test]
fn an_event_the_handler_does_not_take_fails() {
    let Outcome::Fail(error) = __sous_function_dispatch(&request(json!("not an order"))) else {
        panic!("a string was taken for an order");
    };
    assert_eq!(error.code(), sous_function::INVALID_EVENT);
}

#[test]
fn a_response_converts_from_what_a_handler_answers() {
    assert_eq!(Response::from(()), Response::empty());
    assert_eq!(
        Response::from(json!({"ok": true})),
        Response::json(&json!({"ok": true})).expect("JSON")
    );
}
