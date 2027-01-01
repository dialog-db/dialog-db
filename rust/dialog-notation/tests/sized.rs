//! A sized type word, `:natural8`, `:integer128`, names the engine's sized
//! type: an attribute claimed `natural8` is the attribute the engine reads
//! from the descriptor `{"as": "natural:8"}`, with the same identity. The
//! unsized words, `:float`, `:natural`, `:integer`, stay the engine's
//! unsized types, and a float has no sized one.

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
const SIZED: [(&str, &str); 10] = [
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
];

/// The descriptor of the claim declaring `:reading/size` with type `{word}`.
fn declared(word: &str) -> AttributeDescriptor {
    let text = format!(
        "(concept :reading/size :the xyz.reading/size :as {word})\n\
         (concept :reading/item :the xyz.reading/item :as {{:size {word}}})\n\
         (rule (deduce (?r :reading/item {{:size ?size}}))\n  (?r :reading/size ?size))\n"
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
        declared("natural8").reference(),
        declared("natural").reference()
    );
}

#[dialog_common::test]
fn it_refuses_a_size_the_engine_has_no_type_for() {
    let text = "(concept :reading/size :the xyz.reading/size :as float16)\n";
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

/// A float has no size: `float32` and `float64` are refused wherever a type
/// is written, each as the word it is and at the way to it, and nothing of
/// the document is kept.
#[dialog_common::test]
async fn it_refuses_a_sized_float_wherever_a_type_is_written() -> Result<()> {
    let known = "(concept :reading/any :the xyz.reading/any :as any)";
    let program = |word: &str, form: &str| format!("{known}\n{}\n", form.replace("SIZED", word));
    for word in ["float32", "float64"] {
        for form in [
            "(concept :reading/size :the xyz.reading/size :as SIZED)",
            "(concept :reading/size :the xyz.reading/size :as SIZED)",
            "(concept :reading/both :the xyz.reading/both :as {:size SIZED :unit text})",
            "(concept :reading/both :the xyz.reading/both :as {:size (option SIZED)})",
            "(concept :reading/named :the xyz.reading.named :as {text SIZED})",
            "(select (?r :reading/any (SIZED ?v)))",
            "(select (?r :reading/any (:SIZED ?v)))",
            "(select (?r :reading/any (SIZED 0.1)))",
            "(select (?r :reading/any {:size (SIZED ?v)}))",
            "(select {:r ?r :v ?v} (?r :reading/any ?v) (unless (?r :reading/any (SIZED _))))",
            "(rule (deduce (?r :reading/any ?v)) (?r :reading/any (SIZED ?v)))",
            "(rule (deduce (?r :reading/item {:size (SIZED ?v)})) (?r :reading/any ?v))",
            "(induce {:when #{(?r :reading/any (SIZED ?v))} :assert #{(?r :reading/any 1)}})",
        ] {
            let text = program(word, form);
            let checked = check(&Analyzer::new().expect("the prelude"), &text);
            let refused: Vec<_> = checked
                .refusals()
                .filter_map(|said| Some((said.refusal.as_ref()?, said.span?)))
                .collect();
            let [(dialog_notation::Error::SizedFloat(said), span)] = refused.as_slice() else {
                panic!("{form} of {word}: {:?}", checked.diagnostics());
            };
            assert_eq!(said, word, "{form}");
            let at = span.text(&text).map(|at| at.trim_start_matches(':'));
            assert_eq!(at, Some(word), "{form}: {span:?}");
            assert!(checked.steps().is_empty(), "{form}");
            let mut notebook = Notebook::open().await?;
            let submitted = notebook.submit(&text).await;
            assert!(
                matches!(
                    submitted
                        .as_ref()
                        .map_err(|error| error.downcast_ref::<dialog_notation::Error>()),
                    Err(Some(dialog_notation::Error::SizedFloat(said))) if said == word
                ),
                "{form}: {submitted:?}"
            );
            // The claim beside it is not kept either.
            let read = notebook.submit("(select (?r :reading/any ?v))").await;
            assert!(
                matches!(
                    read.as_ref()
                        .map_err(|error| error.downcast_ref::<dialog_notation::Error>()),
                    Err(Some(dialog_notation::Error::Undeclared(_)))
                ),
                "{form}: {read:?}"
            );
        }
    }
    Ok(())
}

/// The words are names where no type is: a case of an enum, a member of a
/// record and a text are kept and read back.
#[dialog_common::test]
async fn it_keeps_the_words_of_the_sized_floats_as_names() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"
            (concept :format/kind :the xyz.format/kind :as #[:float32 :float64])
            (concept :format/widths :the xyz.format/widths :as {:float32 natural})
            (concept :format/label :the xyz.format/label :as text)
            (assert (format:a :format/kind :float32))
            (assert (format:a :format/widths {:float32 4}))
            (assert (format:a :format/label "float64"))
            "#,
        )
        .await?;
    for (read, row) in [
        (
            "(select (?f :format/kind ?k))",
            "(format:a :format/kind :float32)",
        ),
        (
            "(select (?f :format/widths {:float32 ?n}))",
            "(format:a :format/widths {:float32 4})",
        ),
        (
            "(select (?f :format/label ?l))",
            r#"(format:a :format/label "float64")"#,
        ),
    ] {
        assert_eq!(notebook.submit(read).await?.0, vec![row], "{read}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_back_what_it_writes_under_a_sized_type() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"
            (concept :reading/size :the xyz.reading/size :as natural8)
            (concept :reading/item :the xyz.reading/item :as {:size natural8})
            (rule (deduce (?r :reading/item {:size ?size}))
              (?r :reading/size ?size))
            (assert (reading:a :reading/size 25))
            "#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?r :reading/item {:size ?size}))")
            .await?
            .0,
        vec!["(reading:a :reading/item {:size 25})"]
    );
    Ok(())
}
