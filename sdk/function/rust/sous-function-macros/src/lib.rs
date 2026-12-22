//! The `#[handler]` attribute of [`sous-function`](https://docs.rs/sous-function).
//!
//! Use it through `sous_function::handler`; this crate is not meant to be a
//! dependency of its own. See the documentation of `sous-function`.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

use proc_macro::TokenStream;
use proc_macro2::TokenStream as TokenStream2;
use quote::{quote, quote_spanned};
use syn::spanned::Spanned;
use syn::{FnArg, ItemFn, ReturnType};

/// Makes a function the `handle` export of a cs-wasm module.
///
/// The function takes the event and the context of the invocation and
/// answers a result:
///
/// ```ignore
/// use sous_function::{handler, Context, CsError, Response};
///
/// #[handler]
/// fn handle(event: serde_json::Value, ctx: Context) -> Result<Response, CsError> {
///     Response::json(&serde_json::json!({ "event": event, "activation": ctx.activation_id }))
/// }
/// ```
///
/// The event is any type serde decodes from JSON, `serde_json::Value` for
/// any event; the answer is anything that converts into a `Response`. The
/// function stays as it is written. The attribute adds the export `handle`
/// the runtime calls, exported when the target is `wasm32`: it
/// decodes the request, calls the function, and answers its response, fails
/// the invocation with the code of a `CsError` it returns, or ends it with
/// the error of the platform it returns. A module has one handler.
#[proc_macro_attribute]
pub fn handler(attr: TokenStream, item: TokenStream) -> TokenStream {
    match expand(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// The code `#[handler]` writes for item, or why it cannot.
fn expand(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    if !attr.is_empty() {
        return Err(syn::Error::new(
            attr.span(),
            "#[handler] takes no arguments",
        ));
    }
    let function: ItemFn = syn::parse2(item)?;
    let sig = &function.sig;
    if let Some(asyncness) = &sig.asyncness {
        return Err(syn::Error::new(
            asyncness.span(),
            "a handler is not async: cs-wasm runs it to the end in one call, with no executor",
        ));
    }
    if let Some(unsafety) = &sig.unsafety {
        return Err(syn::Error::new(unsafety.span(), "a handler is not unsafe"));
    }
    if let Some(abi) = &sig.abi {
        return Err(syn::Error::new(
            abi.span(),
            "a handler is a Rust function, not extern",
        ));
    }
    if !sig.generics.params.is_empty() || sig.generics.where_clause.is_some() {
        return Err(syn::Error::new(
            sig.generics.span(),
            "a handler has no generic parameters",
        ));
    }
    if sig.variadic.is_some()
        || sig.inputs.len() != 2
        || sig
            .inputs
            .iter()
            .any(|arg| matches!(arg, FnArg::Receiver(_)))
    {
        return Err(syn::Error::new(
            sig.inputs.span(),
            "a handler takes two arguments, the event and the context: fn(event: E, ctx: Context)",
        ));
    }
    if matches!(sig.output, ReturnType::Default) {
        return Err(syn::Error::new(
            sig.span(),
            "a handler answers Result<R, CsError>, where R converts into a Response",
        ));
    }

    let name = &sig.ident;
    let dispatch = quote_spanned! {sig.span()=>
        ::sous_function::__private::dispatch(request, #name)
    };
    Ok(quote! {
        #function

        #[doc(hidden)]
        #[allow(dead_code)]
        fn __sous_function_dispatch(request: &[u8]) -> ::sous_function::__private::Outcome {
            #dispatch
        }

        #[doc(hidden)]
        #[allow(unsafe_code, dead_code)]
        #[cfg_attr(target_arch = "wasm32", unsafe(export_name = "handle"))]
        pub unsafe extern "C" fn __sous_function_handle(request: *mut u8, len: u32) -> u64 {
            // SAFETY: the host calls handle once, with the request it wrote
            // at request, len bytes in room that cs_alloc gave it.
            unsafe { ::sous_function::__private::handle(request, len, __sous_function_dispatch) }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::expand;
    use quote::quote;

    #[test]
    fn a_handler_keeps_its_function_and_gets_the_export() {
        let out = expand(
            quote!(),
            quote! {
                fn handle(event: serde_json::Value, ctx: Context) -> Result<Response, CsError> { todo!() }
            },
        )
        .expect("a handler")
        .to_string();
        for want in [
            "fn handle (event : serde_json :: Value , ctx : Context)",
            "fn __sous_function_dispatch",
            ":: sous_function :: __private :: dispatch (request , handle)",
            "# [cfg_attr (target_arch = \"wasm32\" , unsafe (export_name = \"handle\"))]",
            "pub unsafe extern \"C\" fn __sous_function_handle (request : * mut u8 , len : u32) -> u64",
        ] {
            assert!(out.contains(want), "{want:?} is not in {out}");
        }
    }

    #[test]
    fn what_is_not_a_handler_is_refused() {
        let cases = [
            (
                quote!(name = "x"),
                quote!(
                    fn h(e: E, c: Context) -> R {}
                ),
                "takes no arguments",
            ),
            (
                quote!(),
                quote!(
                    async fn h(e: E, c: Context) -> R {}
                ),
                "not async",
            ),
            (
                quote!(),
                quote!(
                    unsafe fn h(e: E, c: Context) -> R {}
                ),
                "not unsafe",
            ),
            (
                quote!(),
                quote!(
                    extern "C" fn h(e: E, c: Context) -> R {}
                ),
                "not extern",
            ),
            (
                quote!(),
                quote!(
                    fn h<T>(e: T, c: Context) -> R {}
                ),
                "no generic parameters",
            ),
            (
                quote!(),
                quote!(
                    fn h(e: E) -> R {}
                ),
                "two arguments",
            ),
            (
                quote!(),
                quote!(
                    fn h(e: E, c: Context, x: u8) -> R {}
                ),
                "two arguments",
            ),
            (
                quote!(),
                quote!(
                    fn h(e: E, c: Context) {}
                ),
                "answers Result",
            ),
            (
                quote!(),
                quote!(
                    struct NotAFunction;
                ),
                "expected `fn`",
            ),
        ];
        for (attr, item, want) in cases {
            let err = expand(attr, item.clone())
                .expect_err(&item.to_string())
                .to_string();
            assert!(err.contains(want), "{item}: {err:?} does not say {want:?}");
        }
    }
}
