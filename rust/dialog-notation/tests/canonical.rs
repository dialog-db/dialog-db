//! What a concept and a query are kept as: one entity for every spelling
//! of one definition, and another for anything that says another thing.
//!
//! The entity is made of the definition's canonical form: its own name
//! made `@`, its lines or its conditions taken as a set, and its
//! variables named by the engine's labelling. The comment above it, its
//! description, is no part of it.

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

/// A concept of other labels, or of another attribute, is another
/// definition.
#[dialog_common::test]
fn it_makes_another_entity_of_a_concept_that_says_another_thing() -> Result<()> {
    let one = entity(TODO)?;
    assert_ne!(one, entity(&TODO.replace("title:", "name:"))?, "a label");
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

const CARD: &str = "(query (todo/card ?t is: ?card)
    (todo ?t title: ?title)
    (xyz.todo ?t tag: ?tag)
    (is ?card {:title ?title :tag ?tag}))";

/// A query with its conditions in another order, a struct's entries in
/// another order and its variables named otherwise is one entity, and
/// a query is of its own kind.
#[dialog_common::test]
fn it_makes_one_entity_of_two_spellings_of_a_query() -> Result<()> {
    let other = "(query (todo/card ?x is: ?made)
        (is ?made {:tag ?g :title ?y})
        (xyz.todo ?x tag: ?g)
        (todo ?x title: ?y))";
    assert_eq!(entity(CARD)?, entity(other)?);
    assert_eq!(Definition::of(&form(CARD)?)?.kind, Kind::Query);
    Ok(())
}

/// A query of other labels is another definition.
#[dialog_common::test]
fn it_makes_another_entity_of_a_query_of_other_labels() -> Result<()> {
    let labelled = CARD.replace(
        "(todo/card ?t is: ?card)",
        "(todo/card ?t title: ?title is: ?card)",
    );
    assert_ne!(entity(CARD)?, entity(&labelled)?);
    Ok(())
}

const OPEN: &str = "(query (open ?t is: ?x display: :tui)
    (todo ?t title: ?x done: false))";

/// A constant in a head is part of what a query is: another constant is
/// another query, and so is a variable where the constant stood.
#[dialog_common::test]
fn it_makes_another_entity_of_a_query_of_another_head_constant() -> Result<()> {
    let one = entity(OPEN)?;
    assert_ne!(one, entity(&OPEN.replace(":tui", ":web"))?, "a constant");
    assert_ne!(
        one,
        entity(&OPEN.replace("display: :tui", "display: ?display"))?,
        "a variable"
    );
    Ok(())
}

/// A query that asks for itself asks for whatever it is bound as: under
/// two names it is one entity.
#[dialog_common::test]
fn it_makes_one_entity_of_a_recursive_query_under_two_names() -> Result<()> {
    let reach = "(query (reach ?a to: ?c)
        (edge ?a to: ?b)
        (reach ?b to: ?c))";
    let path = "(query (path ?x to: ?z)
        (path ?y to: ?z)
        (edge ?x to: ?y))";
    assert_eq!(entity(reach)?, entity(path)?);
    Ok(())
}

/// A name a query asks for under other labels than its own head's is
/// another binding, not itself: it is kept as the name it is, so a
/// query asking for it is one entity under any name of its own.
#[dialog_common::test]
fn it_keeps_its_own_name_under_other_labels_as_a_name() -> Result<()> {
    let reach = "(query (reach ?a to: ?b) (reach ?a via: ?b))";
    let path = "(query (path ?a to: ?b) (reach ?a via: ?b))";
    let renamed = "(query (path ?a to: ?b) (path ?a via: ?b))";
    assert_eq!(entity(reach)?, entity(path)?);
    assert_ne!(entity(path)?, entity(renamed)?);
    Ok(())
}

/// A query asking for another name is another entity than one asking
/// for itself.
#[dialog_common::test]
fn it_keeps_a_query_of_another_name_apart_from_one_of_itself() -> Result<()> {
    let other = "(query (reach ?a to: ?b) (edge ?a to: ?b))";
    let itself = "(query (edge ?a to: ?b) (edge ?a to: ?b))";
    assert_ne!(entity(other)?, entity(itself)?);
    Ok(())
}

/// A symmetric query, whose two variables only their labels tell apart,
/// is one entity whichever way it is spelled.
#[dialog_common::test]
fn it_makes_one_entity_of_two_spellings_of_a_symmetric_query() -> Result<()> {
    let one = "(query (mutual ?a with: ?b)
        (follows ?a of: ?b)
        (follows ?b of: ?a))";
    let other = "(query (mutual ?q with: ?p)
        (follows ?p of: ?q)
        (follows ?q of: ?p))";
    assert_eq!(entity(one)?, entity(other)?);
    Ok(())
}

const ROW: &str = "(query (todo/row ?t is: ?v)
    (todo ?t title: ?x)
    (view ?v [:li {:class \"todo\"} ?x]))";

/// Two spellings of a view are one entity, and another template is
/// another view.
#[dialog_common::test]
fn it_makes_one_entity_of_two_spellings_of_a_view() -> Result<()> {
    let other = "(query (todo/row ?item is: ?shown)
        (view ?shown [:li {:class \"todo\"} ?title])
        (todo ?item title: ?title))";
    assert_eq!(entity(ROW)?, entity(other)?);
    assert_ne!(entity(ROW)?, entity(&ROW.replace(":li", ":p"))?);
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
