//! A sized type word, `:float64`, `:natural8`, `:integer128`, names
//! the engine's sized type: an attribute claimed `float64` is
//! the attribute the engine reads from the descriptor
//! `{"as": "float:64"}`, with the same identity. The unsized words,
//! `:float`, `:natural`, `:integer`, stay the engine's unsized types.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Declaration};
use dialog_query::AttributeDescriptor;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The word each sized type is written with, and the type's entity.
const SIZED: [(&str, &str); 12] = [
    ("natural8", "natural:8"),
    ("natural16", "natural:16"),
    ("natural32", "natural:32"),
    ("natural64", "natural:64"),
    ("natural128", "natural:128"),
    ("integer8", "integer:8"),
    ("integer16", "integer:16"),
    ("integer32", "integer:32"),
    ("integer64", "integer:64"),
    ("integer128", "integer:128"),
    ("float32", "float:32"),
    ("float64", "float:64"),
];

/// The descriptor of the claim declaring `:reading/size` with type `{word}`.
fn declared(word: &str) -> AttributeDescriptor {
    let text = format!(
        "(claim (:reading/size {word}) :xyz.reading/size)\n\
         (concept (?r :reading/item {{:size ?size}})\n  (?r :reading/size ?size))\n"
    );
    let checked = check(&Analyzer::new().expect("the prelude"), &text);
    assert!(
        checked.refusals().next().is_none(),
        "{text}\n{:?}",
        checked.diagnostics()
    );
    let Some(Declaration::Concept(concept)) = checked
        .declarations()
        .iter()
        .find(|d| matches!(d, Declaration::Concept(_)))
    else {
        panic!("a concept: {:?}", checked.declarations());
    };
    concept.lines[0]
        .descriptor
        .clone()
        .expect("the line's descriptor")
}

/// The descriptor the engine reads from JSON naming the type `uri`.
fn engine(uri: &str) -> AttributeDescriptor {
    serde_json::from_value(serde_json::json!({
        "the": "xyz.reading/size",
        "as": uri,
        "cardinality": "one",
    }))
    .expect("the engine reads the descriptor")
}

#[dialog_common::test]
fn it_gives_a_sized_attribute_the_identity_the_engine_gives_its_descriptor() {
    for (word, uri) in SIZED {
        let declared = declared(word);
        assert_eq!(
            declared.reference(),
            engine(uri).reference(),
            ":{word} is {uri}"
        );
    }
}

#[dialog_common::test]
fn it_keeps_an_unsized_word_the_unsized_type() {
    for (word, uri) in [
        ("natural", "natural:"),
        ("integer", "integer:"),
        ("float", "float:"),
    ] {
        assert_eq!(
            declared(word).reference(),
            engine(uri).reference(),
            ":{word} is {uri}"
        );
    }
}

#[dialog_common::test]
fn it_tells_a_sized_attribute_from_its_unsized_one() {
    assert_ne!(
        declared("float64").reference(),
        declared("float").reference()
    );
}

#[dialog_common::test]
fn it_refuses_a_size_the_engine_has_no_type_for() {
    let text = "(claim (:reading/size float16) :xyz.reading/size)\n";
    let checked = check(&Analyzer::new().expect("the prelude"), text);
    let refused: Vec<_> = checked
        .refusals()
        .filter_map(|r| r.refusal.as_ref())
        .collect();
    assert!(
        matches!(refused.as_slice(), [dialog_notation::Error::Refused(msg)] if msg.contains("float16")),
        "{refused:?}"
    );
}

#[dialog_common::test]
async fn it_reads_back_what_it_writes_under_a_sized_type() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"
            (claim (:reading/size float64) :xyz.reading/size)
            (concept (?r :reading/item {:size ?size})
              (?r :reading/size ?size))
            (assert (reading:a :reading/size 2.5))
            "#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?r :reading/item {:size ?size}))")
            .await?
            .0,
        vec!["(reading:a :reading/item {:size 2.5})"]
    );
    Ok(())
}
