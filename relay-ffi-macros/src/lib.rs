//! Macros for [`relay-ffi`].
//!
//! [`relay-ffi`]: ../relay_ffi/index.html

#![warn(missing_docs)]
#![doc(
    html_logo_url = "https://raw.githubusercontent.com/getsentry/relay/master/artwork/relay-icon.png",
    html_favicon_url = "https://raw.githubusercontent.com/getsentry/relay/master/artwork/relay-icon.png"
)]
#![allow(clippy::derive_partial_eq_without_eq)]

use proc_macro::TokenStream;
use quote::ToTokens;
use syn::fold::Fold;

struct CatchUnwind;

impl CatchUnwind {
    fn fold(&mut self, input: TokenStream) -> TokenStream {
        let f = syn::parse(input).expect("#[catch_unwind] can only be applied to functions");
        self.fold_item_fn(f).to_token_stream().into()
    }
}

impl Fold for CatchUnwind {
    fn fold_item_fn(&mut self, i: syn::ItemFn) -> syn::ItemFn {
        if !matches!(i.sig.safety, syn::Safety::Unsafe(_)) {
            panic!("#[catch_unwind] requires `unsafe fn`");
        }

        let inner = i.block;
        let folded = quote::quote! {{
            ::relay_ffi::__internal::catch_errors(|| {
                let __ret = #inner;

                #[allow(unreachable_code)]
                Ok(__ret)
            })
        }};

        let block = Box::new(syn::parse2(folded).unwrap());
        syn::ItemFn { block, ..i }
    }
}

/// Captures errors and panics in a thread-local on `unsafe` functions.
///
/// See [`relay-ffi` documentation] for more information.
///
/// # Examples
///
/// ```ignore
/// use relay_ffi::catch_unwind;
///
/// #[no_mangle]
/// #[catch_unwind]
/// pub unsafe extern "C" fn run_ffi() -> i32 {
///     "invalid".parse()?
/// }
/// ```
///
/// [`relay-ffi` documentation]: ../relay_ffi/index.html
#[proc_macro_attribute]
pub fn catch_unwind(_attr: TokenStream, item: TokenStream) -> TokenStream {
    CatchUnwind.fold(item)
}
