//! A concept infers its claim (`design/layer-resolution/journal.md`,
//! 2026-12-09): a concept named in full, and a view, derives into the
//! claim it infers for itself, its record typed by the
//! claims its premises fit, an enum kept an enum, in whatever order the
//! concepts are written.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::phase::claim::{Cardinality, Field};
use dialog_notation::phase::{self, Claim, Relations, Type};
use dialog_notation::{Analyzer, Error};

/// The claims of a todo, and the concept of its model.
const MODEL: &str = "(concept :todo/title :the app.todo/title :as text)
(concept :todo/status :the app.todo/status :as [:done :todo])
(rule (deduce (?todo :demo.todo/model {:title ?title :status ?status}))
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
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, text);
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

/// A concept named in full, which no claim declares, infers its claim: its
/// record's members, each of any type, as another definition may bind
/// another (#1295), kept under that name, one a subject: an unstarred
/// relation elects one whole candidate (`design/notation-integration.md`,
/// A1).
#[dialog_common::test]
fn it_infers_a_concepts_claim_from_its_premises() -> Result<()> {
    let claim = the_claim(MODEL, "demo.todo/model")?;
    assert_eq!(
        claim.value,
        record(&[("status", Type::Any), ("title", Type::Any)])
    );
    assert_eq!(claim.the, "demo.todo/model");
    assert_eq!(claim.cardinality, Cardinality::One);
    assert_eq!(claim.layer, None);
    assert!(claim.concept);
    assert!(refusals(MODEL)?.is_empty());
    // A claim the document declares of the name is the one it derives
    // into, as before.
    let declared = the_claim(
        &format!(
            "{}\n(concept :todo/model :the app.todo/model
                   :as {{:title text :status [:done :todo]}})",
            MODEL.replace(":demo.todo/model", ":todo/model")
        ),
        "todo/model",
    )?;
    assert_eq!(declared.the, "app.todo/model");
    Ok(())
}

/// A chain of concepts infers its claims in any order: each reads the one
/// after it, and they are written last first.
#[dialog_common::test]
fn it_infers_a_chain_of_concepts_written_in_reverse() -> Result<()> {
    let chain = "(concept :todo/title :the app.todo/title :as text)
       (concept :todo/status :the app.todo/status :as [:done :todo])
       (rule (deduce (?t :demo.todo/third {:status ?s :title ?x})) (?t :demo.todo/second {:status ?s :title ?x}))
       (rule (deduce (?t :demo.todo/second {:status ?s :title ?x})) (?t :demo.todo/first {:status ?s :title ?x}))
       (rule (deduce (?t :demo.todo/first {:status ?s :title ?x})) (?t :todo/title ?x) (?t :todo/status ?s))";
    let expected = record(&[("status", Type::Any), ("title", Type::Any)]);
    for name in ["demo.todo/first", "demo.todo/second", "demo.todo/third"] {
        assert_eq!(the_claim(chain, name)?.value, expected, "{name}");
    }
    let refused = refusals(chain)?;
    assert!(refused.is_empty(), "{refused:?}");
    Ok(())
}

/// Two definitions of a concept that infers its claim are alternatives,
/// whatever members their heads have: the claim has every member of either,
/// and one that is not in both may be missing.
#[dialog_common::test]
fn it_infers_the_members_of_every_definition_of_a_concept() -> Result<()> {
    let text = "(concept :todo/title :the app.todo/title :as text)
       (concept :todo/status :the app.todo/status :as [:done :todo])
       (rule (deduce (?t :demo.todo/card {:title ?x})) (?t :todo/title ?x))
       (rule (deduce (?t :demo.todo/card {:title ?x :status ?s})) (?t :todo/title ?x) (?t :todo/status ?s))";
    assert!(refusals(text)?.is_empty());
    let Type::Record(members) = the_claim(text, "demo.todo/card")?.value else {
        panic!("a record");
    };
    let members: Vec<_> = members
        .iter()
        .map(|(name, field)| (name.as_str(), field.optional))
        .collect();
    assert_eq!(members, [("status", true), ("title", false)]);
    // Two definitions of one head are alternatives.
    let alternatives = "(concept :todo/title :the app.todo/title :as text)
       (concept :todo/note :the app.todo/note :as text)
       (rule (deduce (?t :demo.todo/card {:title ?x})) (?t :todo/title ?x))
       (rule (deduce (?t :demo.todo/card {:title ?x})) (?t :todo/note ?x))";
    assert!(refusals(alternatives)?.is_empty());
    Ok(())
}
