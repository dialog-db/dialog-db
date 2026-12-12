//! A concept infers its claim (`design/layer-resolution/journal.md`,
//! 2026-12-09): a concept of a short name that no claim declares
//! derives into the claim it infers for itself, its record typed by the
//! claims its premises fit, an enum kept an enum, in whatever order the
//! concepts are written.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::claim::{Cardinality, Field};
use dialog_notation::phase::{self, Claim, Relations, Type};
use dialog_notation::{Analyzer, Error, check};

/// The claims of a todo, and the concept of its model.
const MODEL: &str = "(claim (:todo/title text) :app.todo/title)
(claim (:todo/status [:done :todo]) :app.todo/status)
(concept (?todo :todo/model {:title ?title :status ?status})
  (?todo :todo/title ?title)
  (?todo :todo/status ?status))";

/// The claims `text` declares of the short name `name`, and what was
/// refused declaring them.
fn declared(text: &str, name: &str) -> Result<(Vec<Claim>, Vec<Error>)> {
    let mut relations = Relations::new();
    let refused = phase::declare(&phase::read(text)?, &mut relations);
    Ok((
        relations.claims(name).to_vec(),
        refused.into_iter().map(|(_, (_, error))| error).collect(),
    ))
}

/// The one claim `text` declares of `name`, nothing refused.
fn the_claim(text: &str, name: &str) -> Result<Claim> {
    let (claims, refused) = declared(text, name)?;
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let [claim] = claims
        .try_into()
        .map_err(|claims| anyhow::anyhow!("one claim of {name}: {claims:?}"))?;
    Ok(claim)
}

/// The refusals `text` meets.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// A record type of `members`, each required.
fn record(members: &[(&str, Type)]) -> Type {
    Type::Record(
        members
            .iter()
            .map(|(name, kind)| {
                (
                    name.to_string(),
                    Field {
                        kind: kind.clone(),
                        optional: false,
                    },
                )
            })
            .collect(),
    )
}

/// A concept no claim declares infers its claim: its record's members
/// typed by the claims its premises fit, an enum the enum, kept under
/// its short name in the domain `concept`, one a subject: an unstarred
/// relation elects one whole candidate (`design/notation-integration.md`,
/// A1).
#[dialog_common::test]
fn it_infers_a_concepts_claim_from_its_premises() -> Result<()> {
    let claim = the_claim(MODEL, "todo/model")?;
    assert_eq!(
        claim.value,
        record(&[
            ("status", Type::Enum(vec!["done".into(), "todo".into()])),
            ("title", Type::Word("text".into())),
        ])
    );
    assert_eq!(claim.the, "concept.todo/model");
    assert_eq!(claim.cardinality, Cardinality::One);
    assert_eq!(claim.layer, None);
    assert!(claim.concept);
    assert!(refusals(MODEL)?.is_empty());
    // A claim the document declares of the name is the one it derives
    // into, as before.
    let declared = the_claim(
        &format!(
            "{MODEL}\n(claim (:todo/model {{:title text :status [:done :todo]}}) \
             {{:the :app.todo/model :cardinality :many}})"
        ),
        "todo/model",
    )?;
    assert_eq!(declared.the, "app.todo/model");
    Ok(())
}

/// A chain of concepts is typed in any order: each reads the one after
/// it, and they are written last first.
#[dialog_common::test]
fn it_infers_a_chain_of_concepts_written_in_reverse() -> Result<()> {
    let chain = "(claim (:todo/title text) :app.todo/title)
       (claim (:todo/status [:done :todo]) :app.todo/status)
       (concept (?t :todo/third {:status ?s :title ?x}) (?t :todo/second {:status ?s :title ?x}))
       (concept (?t :todo/second {:status ?s :title ?x}) (?t :todo/first {:status ?s :title ?x}))
       (concept (?t :todo/first {:status ?s :title ?x}) (?t :todo/title ?x) (?t :todo/status ?s))";
    let expected = record(&[
        ("status", Type::Enum(vec!["done".into(), "todo".into()])),
        ("title", Type::Word("text".into())),
    ]);
    for name in ["todo/first", "todo/second", "todo/third"] {
        assert_eq!(the_claim(chain, name)?.value, expected, "{name}");
    }
    let refused = refusals(chain)?;
    assert!(refused.is_empty(), "{refused:?}");
    Ok(())
}

/// Two definitions of a concept that infers its claim give its head the
/// same members; two that do not are refused, naming both heads.
#[dialog_common::test]
fn it_refuses_definitions_of_a_concept_whose_heads_differ() -> Result<()> {
    let text = "(claim (:todo/title text) :app.todo/title)
       (claim (:todo/status [:done :todo]) :app.todo/status)
       (concept (?t :todo/card {:title ?x}) (?t :todo/title ?x))
       (concept (?t :todo/card {:title ?x :status ?s}) (?t :todo/title ?x) (?t :todo/status ?s))";
    let refused = refusals(text)?;
    assert!(
        matches!(refused.as_slice(), [Error::Unlike(first, second, name)]
            if first == "(?t :todo/card {:title ?x})"
                && second == "(?t :todo/card {:title ?x :status ?s})"
                && name == ":todo/card"),
        "{refused:?}"
    );
    // Two definitions of one head are alternatives.
    let alternatives = "(claim (:todo/title text) :app.todo/title)
       (claim (:todo/note text) :app.todo/note)
       (concept (?t :todo/card {:title ?x}) (?t :todo/title ?x))
       (concept (?t :todo/card {:title ?x}) (?t :todo/note ?x))";
    assert!(refusals(alternatives)?.is_empty());
    Ok(())
}
