//! The macros this repository defines for the old expander
//! (`dialog_notation::phase::Rules`), what the old expander makes of the
//! forms that use them, and what that costs.
//!
//! The rules about syntax that replace the expander (#1461) are to give
//! the same, or what a decision says instead, at about the same cost
//! (#1462). `corpus.rs` holds the macros in both spellings, and
//! `expected.txt` the old expander's results. `driver.rs` runs the new
//! spelling on the driver; it is not built here, where there is no
//! driver, and says how to run it.
//!
//! ```sh
//! # check the results kept against the old expander
//! cargo test -p dialog-notation --example expander_corpus
//! # write them again
//! cargo run -p dialog-notation --example expander_corpus -- write
//! # what it costs: see `measure.rs`
//! cargo run -p dialog-notation --example expander_corpus -- measure 400
//! ```

#[cfg(target_arch = "wasm32")]
fn main() {}

#[cfg(not(target_arch = "wasm32"))]
fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        [] => old::check(),
        ["write"] => {
            let path = concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/examples/expander_corpus/expected.txt"
            );
            Ok(std::fs::write(path, old::written()?)?)
        }
        ["measure", rules] => measure::run(rules.parse()?, None),
        ["measure", rules, step] => measure::run(rules.parse()?, Some(step)),
        _ => anyhow::bail!("expander_corpus [write | measure RULES [STEP | none]]"),
    }
}

#[cfg(any(test, not(target_arch = "wasm32")))]
mod compare;
#[cfg(any(test, not(target_arch = "wasm32")))]
#[allow(dead_code)]
mod corpus;
#[cfg(not(target_arch = "wasm32"))]
mod measure;
#[cfg(any(test, not(target_arch = "wasm32")))]
mod old;

#[cfg(test)]
mod tests {
    use anyhow::Result;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// The old expander gives every form of the corpus the result
    /// `expected.txt` keeps.
    #[dialog_common::test]
    fn the_old_expander_gives_what_is_kept() -> Result<()> {
        super::old::check()
    }
}
