//! What a concept is kept as: one entity for every spelling of one
//! definition, and another for anything that says another thing.
//!
//! The entity is made of the definition's canonical form, normalized as
//! a stored rule's is (the maintainer, 2026-12-02: "Compiled definition
//! should do same normalization trick as rules to have canonical
//! entities"): its own name made `@`, its head's labels made positional,
//! its lines taken as a set, and its variables named by the engine's
//! labelling. A name and a label are where a definition is bound, not
//! what it is. The comment above it, its description, is no part of it
//! either.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Entity;
use dialog_notation::definition::{Definition, Kind};
use dialog_notation::{Error, Syntax, parse};

/// The one form `text` reads as.
fn form(text: &str) -> Result<Syntax> {
    let mut forms = parse(text)?;
    anyhow::ensure!(forms.len() == 1, "one form: {text}");
    Ok(forms.remove(0))
}

/// The entity of the definition `text` is.
fn entity(text: &str) -> Result<Entity> {
    Ok(Definition::of(&form(text)?)?.entity)
}

const TODO: &str = "(concept (todo ?t title: ?x done: ?d)
    (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one)
    (xyz.todo/done of: ?t is: ?d as: :boolean cardinality: :one))";

/// Two spellings of one concept, its variables named otherwise, its
/// fields and its lines in another order, are one entity.
#[dialog_common::test]
fn it_makes_one_entity_of_two_spellings_of_a_concept() -> Result<()> {
    let other = "(concept (todo ?e done: ?b title: ?y)
        (xyz.todo/done of: ?e is: ?b cardinality: :one as: :boolean)
        (xyz.todo/title of: ?e is: ?y as: :text cardinality: :one))";
    assert_eq!(entity(TODO)?, entity(other)?);
    Ok(())
}

/// The entity is under the scheme of a definition, and the definition is
/// of the kind its form says, keeping the form as written.
#[dialog_common::test]
fn it_keeps_a_concept_as_written_under_a_definitions_entity() -> Result<()> {
    let written = form(TODO)?;
    let definition = Definition::of(&written)?;
    assert!(
        definition.entity.as_str().starts_with("definition:"),
        "{}",
        definition.entity
    );
    assert_eq!(definition.kind, Kind::Concept);
    assert_eq!(definition.form, written);
    assert_eq!(
        format!("definition:{}", definition.hash()),
        definition.entity.as_str()
    );
    Ok(())
}

/// A definition's name is where it is bound, not what it is: one
/// concept under two names is one entity.
#[dialog_common::test]
fn it_leaves_the_name_out_of_a_definitions_entity() -> Result<()> {
    assert_eq!(entity(TODO)?, entity(&TODO.replace("(todo ", "(task "))?);
    Ok(())
}

/// A concept's labels are naming: the same lines under other labels
/// and another name are one entity.
#[dialog_common::test]
fn it_leaves_the_labels_out_of_a_concepts_entity() -> Result<()> {
    let relabelled = TODO
        .replace("(todo ", "(task ")
        .replace("title:", "name:")
        .replace("done:", "finished:");
    assert_eq!(entity(TODO)?, entity(&relabelled)?);
    Ok(())
}

/// Which label holds which line is naming too: two fields of one type
/// with their labels swapped are one concept.
#[dialog_common::test]
fn it_leaves_out_which_label_holds_which_line() -> Result<()> {
    let one = "(concept (pair ?p left: ?a right: ?b)
        (xyz.pair/first of: ?p is: ?a as: :text cardinality: :one)
        (xyz.pair/second of: ?p is: ?b as: :text cardinality: :one))";
    let swapped = "(concept (pair ?p right: ?a left: ?b)
        (xyz.pair/first of: ?p is: ?a as: :text cardinality: :one)
        (xyz.pair/second of: ?p is: ?b as: :text cardinality: :one))";
    assert_eq!(entity(one)?, entity(swapped)?);
    Ok(())
}

/// A concept of another attribute, another type or another field is
/// another definition.
#[dialog_common::test]
fn it_makes_another_entity_of_a_concept_that_says_another_thing() -> Result<()> {
    let one = entity(TODO)?;
    let fewer = "(concept (todo ?t title: ?x)
        (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one))";
    assert_ne!(one, entity(fewer)?, "a field");
    assert_ne!(
        one,
        entity(&TODO.replace("xyz.todo/title", "xyz.todo/name"))?,
        "an attribute"
    );
    assert_ne!(one, entity(&TODO.replace(":text", ":integer"))?, "a type");
    Ok(())
}

/// An optional field is another definition than a field that must be
/// there.
#[dialog_common::test]
fn it_makes_another_entity_of_an_optional_field() -> Result<()> {
    let optional = TODO.replace(
        "as: :boolean cardinality: :one)",
        "as: :boolean cardinality: :one optional: true)",
    );
    assert_ne!(entity(TODO)?, entity(&optional)?);
    Ok(())
}

/// The comment above a definition is its description, and no part of
/// what is hashed.
#[dialog_common::test]
fn it_leaves_a_definitions_entity_as_it_is_whatever_its_description() -> Result<()> {
    let described = format!("; What there is to do.\n{TODO}");
    assert_eq!(entity(TODO)?, entity(&described)?);
    Ok(())
}

/// Two spellings of a keyed concept, its key named otherwise, are one
/// entity.
#[dialog_common::test]
fn it_makes_one_entity_of_two_spellings_of_a_keyed_concept() -> Result<()> {
    let one = "(concept (nb/blocks ?n key: ?k block: ?b)
        (xyz.nb/?k of: ?n is: ?b as: :entity cardinality: :one by: :position))";
    let other = "(concept (nb/blocks ?book block: ?item key: ?at)
        (xyz.nb/?at of: ?book is: ?item as: :entity cardinality: :one by: :position))";
    assert_eq!(entity(one)?, entity(other)?);
    Ok(())
}

/// A form that defines nothing has no definition.
#[dialog_common::test]
fn it_refuses_a_form_that_defines_nothing() -> Result<()> {
    let written = form("(assert (xyz.todo/title of: todo:a is: \"Milk\"))")?;
    let made = Definition::of(&written);
    assert!(matches!(made, Err(Error::Refused(_))), "{made:?}");
    Ok(())
}
