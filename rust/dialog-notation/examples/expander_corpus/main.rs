//! The macros this repository defined for the old expander
//! (`dialog_notation::phase::Words`), what it made of the forms that use
//! them, and the same macros on the driver that replaces it (#1461), with
//! what that costs (#1462).
//!
//! `corpus.rs` holds the macros in both spellings, and `expected.txt` the
//! old expander's results. This branch's old expander no longer reads
//! `(expand …)`, so what wrote and measured those is not here: it is
//! `old.rs` and `measure.rs` beside this file at commit `2666f9e2f`.
//!
//! ```sh
//! # the driver against the results kept
//! cargo test -p dialog-notation --example expander_corpus
//! # what it costs: see `driver_cost.rs`
//! cargo run -p dialog-notation --example expander_corpus -- cost 400
//! # and a document that uses stored rules: see `stored_cost.rs`
//! cargo run -p dialog-notation --example expander_corpus -- stored 100 20
//! ```

#[cfg(any(target_arch = "wasm32", not(feature = "repository")))]
fn main() {}

#[cfg(all(not(target_arch = "wasm32"), feature = "repository"))]
fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["cost", rules] => driver_cost::run(rules.parse()?, None, 100),
        ["cost", rules, step] => driver_cost::run(rules.parse()?, Some(step), 100),
        ["cost", rules, step, forms] => {
            driver_cost::run(rules.parse()?, Some(step), forms.parse()?)
        }
        ["stored", rules, document] => stored_cost::run(rules.parse()?, document),
        _ => anyhow::bail!(
            "expander_corpus cost RULES [STEP [FORMS]] | stored RULES none|WORDS|chain|spare|sets"
        ),
    }
}

#[cfg(all(test, feature = "repository"))]
mod compare;
#[cfg(all(test, feature = "repository"))]
#[allow(dead_code)]
mod corpus;
#[cfg(all(test, feature = "repository"))]
mod driver;
#[cfg(all(not(target_arch = "wasm32"), feature = "repository"))]
mod driver_cost;
#[cfg(all(not(target_arch = "wasm32"), feature = "repository"))]
mod stored_cost;
