//! Attributes are stored on the branch (R54): a rule's install declares
//! every attribute it names, an application declares one through
//! `Transaction::declare`, and `Branch::attributes` reads them back by
//! identifier, all types and cardinalities at once, or by entity.
//!
//! - installing a deduction and an induction declares the attributes
//!   each names, and installing them again changes nothing held;
//! - two attributes over one identifier under two types are two
//!   declarations, both listed;
//! - an application's own write of `dialog.attribute/*` is refused,
//!   `ReservedRelation`, and writes nothing;
//! - a peer's declaration that is no attribute (an unknown type word, no
//!   cardinality, two types, an identifier naming no relation, one that
//!   does not hash to its entity) is set aside and reported, the branch
//!   still opens, and every other declaration and fact reads as before.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::declaration::{cardinality_attr, identifier_attr, type_attr};
use dialog_query::attribute::{AttributeDescriptor, Declaration, DeclarationError, The};
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Type};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Declared};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A deduction concluding `note/summary`'s text from `doc/title`.
fn deduction() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": {
            "the": "note/summary", "as": "text:", "description": "A note's summary"
        } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } }
            }
        }]
    }))?)
}

/// An induction writing `doc/seen`'s text from `doc/title`.
fn induction() -> Result<InductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "text": { "the": "doc/seen", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } }
            }
        }]
    }))?)
}

/// The attribute over `relation` under `kind`, cardinality one.
fn attribute(relation: &str, kind: Type) -> Result<AttributeDescriptor> {
    Ok(AttributeDescriptor::new(
        relation.parse()?,
        "",
        Cardinality::One,
        Some(kind),
    ))
}

/// An identifier.
fn identifier(text: &str) -> Result<The> {
    Ok(text.parse()?)
}

/// What `branch` holds of `entity`, every attribute.
async fn held<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    entity: &Entity,
) -> Result<Vec<dialog_corpus::Fact>> {
    Ok(branch
        .claims()
        .select(dialog_corpus::Selector::new().of(entity.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?)
}

/// A branch named `name` holding `doc:1`'s title.
async fn seeded<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    name: &str,
) -> Result<(crate::Repository<dialog_credentials::Credential>, Branch)> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch(name).open().perform(session).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of("doc:1".parse::<Entity>()?)
                .is("hello".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok((repo, branch))
}

/// Installing rules declares what they name, once.
async fn install_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_repo, branch) = seeded(session, peer, "main").await?;
    assert_eq!(
        branch.attributes().all(session).await?,
        Declared::default(),
        "nothing is declared before a rule is installed"
    );
    let (deduction, induction) = (deduction()?, induction()?);
    branch
        .transaction()
        .assert(&deduction)
        .assert(&induction)
        .commit()
        .publish()
        .perform(session)
        .await?;

    let summary = branch
        .attributes()
        .named(&identifier("note/summary")?, session)
        .await?;
    assert_eq!(
        summary.attributes,
        vec![AttributeDescriptor::new(
            "note/summary".parse()?,
            "",
            Cardinality::One,
            Some(Type::String),
        )],
        "the deduction's head is declared; a stored rule body holds no description"
    );
    assert!(summary.set_aside.is_empty());
    for (relation, by) in [
        ("doc/title", "both bodies"),
        ("doc/seen", "the induction's head"),
    ] {
        let declared = branch
            .attributes()
            .named(&identifier(relation)?, session)
            .await?;
        assert_eq!(
            declared.attributes,
            vec![attribute(relation, Type::String)?],
            "{relation}, named by {by}, is declared"
        );
    }

    let all = branch.attributes().all(session).await?;
    assert_eq!(all.attributes.len(), 3, "{all:?}");
    let entity = Entity::from(attribute("doc/title", Type::String)?);
    let before = held(&branch, session, &entity).await?;
    assert_eq!(before.len(), 3, "identifier, type and cardinality");

    // Installing both again, and declaring one of their attributes, holds
    // what was held: the same entities and facts.
    branch
        .transaction()
        .assert(&deduction)
        .assert(&induction)
        .declare(&attribute("doc/title", Type::String)?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(branch.attributes().all(session).await?, all);
    assert_eq!(held(&branch, session, &entity).await?, before);
    Ok(())
}

/// Declaring two attributes over one identifier lists both; each is found
/// by its entity; an application cannot write a declaration itself.
async fn declare_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_repo, branch) = seeded(session, peer, "main").await?;
    let text = attribute("note/value", Type::String)?;
    let integer = AttributeDescriptor::new(
        "note/value".parse()?,
        "A count",
        Cardinality::Many,
        Some(Type::SignedInt),
    );
    branch
        .transaction()
        .declare(&text)?
        .declare(&integer)?
        .commit()
        .publish()
        .perform(session)
        .await?;

    let declared = branch
        .attributes()
        .named(&identifier("note/value")?, session)
        .await?;
    assert_eq!(declared.attributes.len(), 2, "{declared:?}");
    assert!(declared.attributes.contains(&text));
    assert!(declared.attributes.contains(&integer));
    assert!(declared.set_aside.is_empty());

    assert_eq!(
        branch
            .attributes()
            .get(&Entity::from(integer.clone()), session)
            .await?,
        Some(Ok(integer.clone()))
    );
    assert_eq!(
        branch
            .attributes()
            .get(
                &Entity::from(attribute("note/other", Type::String)?),
                session
            )
            .await?,
        None,
        "an attribute never declared is not found"
    );

    // An application's own write of a declaration is refused, and writes
    // nothing.
    let target = Entity::from(attribute("note/forged", Type::String)?);
    for (the, is) in [
        (identifier_attr(), "note/forged"),
        (type_attr(), "text:"),
        (cardinality_attr(), "one"),
    ] {
        let before = branch.revision();
        let committed = branch
            .transaction()
            .assert(AttributeStatement {
                the: the.to_string().parse()?,
                of: target.clone(),
                is: Value::String(is.into()),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(
            matches!(
                &committed,
                Err(crate::CommitError::Fact(
                    dialog_corpus::DialogCorpusError::ReservedRelation(said)
                )) if *said == the.to_string()
            ),
            "{the}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{the}: nothing is written");
    }
    assert!(held(&branch, session, &target).await?.is_empty());
    assert_eq!(branch.attributes().get(&target, session).await?, None);
    Ok(())
}

/// A peer's declarations, good and bad, arriving through a pull.
async fn peer_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (repo, local) = seeded(session, peer, "peered").await?;
    let own = attribute("note/own", Type::Boolean)?;
    local
        .transaction()
        .declare(&own)?
        .commit()
        .publish()
        .perform(session)
        .await?;

    let good = attribute("peer/good", Type::String)?;
    let mut changes = Changes::new();
    Declaration::of(&good)?.assert(&mut changes);
    let write = |changes: &mut Changes, of: &Entity, the: Relation, is: &str| {
        changes.associate(the, of.clone(), Value::String(is.into()), Cardinality::Many);
    };
    // An unknown type word.
    let coloured = Entity::from(attribute("peer/coloured", Type::String)?);
    write(&mut changes, &coloured, identifier_attr(), "peer/coloured");
    write(&mut changes, &coloured, type_attr(), "colour:");
    write(&mut changes, &coloured, cardinality_attr(), "one");
    // No cardinality.
    let uncounted = Entity::from(attribute("peer/uncounted", Type::String)?);
    write(
        &mut changes,
        &uncounted,
        identifier_attr(),
        "peer/uncounted",
    );
    write(&mut changes, &uncounted, type_attr(), "text:");
    // Two types where one is expected.
    let doubled = Entity::from(attribute("peer/doubled", Type::String)?);
    Declaration::of(&attribute("peer/doubled", Type::String)?)?.assert(&mut changes);
    write(&mut changes, &doubled, type_attr(), "integer:");
    // An identifier that names no relation.
    let unnamed = Entity::from(attribute("peer/unnamed", Type::String)?);
    write(&mut changes, &unnamed, identifier_attr(), "no relation");
    write(&mut changes, &unnamed, type_attr(), "text:");
    write(&mut changes, &unnamed, cardinality_attr(), "one");
    // A declaration stored on an entity it does not hash to.
    let forged = Entity::from(attribute("peer/forged", Type::String)?);
    write(&mut changes, &forged, identifier_attr(), "peer/forged");
    write(&mut changes, &forged, type_attr(), "integer:");
    write(&mut changes, &forged, cardinality_attr(), "one");

    let remote = repo.branch("remote").open().perform(session).await?;
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;

    // The branch opens, and every other declaration and fact reads.
    let local = repo.branch("peered").open().perform(session).await?;
    let title = held(&local, session, &"doc:1".parse()?).await?;
    assert_eq!(title.len(), 1, "doc:1's title reads: {title:?}");
    assert_eq!(
        local
            .attributes()
            .named(&identifier("peer/good")?, session)
            .await?,
        Declared {
            attributes: vec![good.clone()],
            set_aside: Vec::new(),
        }
    );
    assert_eq!(
        local
            .attributes()
            .named(&identifier("note/own")?, session)
            .await?
            .attributes,
        vec![own.clone()]
    );

    let all = local.attributes().all(session).await?;
    assert_eq!(all.attributes.len(), 2, "the good and the own: {all:?}");
    assert!(all.attributes.contains(&good) && all.attributes.contains(&own));
    let reason = |entity: &Entity| {
        all.set_aside
            .iter()
            .find(|aside| aside.entity == *entity)
            .map(|aside| aside.reason.clone())
    };
    assert!(
        matches!(reason(&coloured), Some(DeclarationError::Type(word)) if word == "colour:"),
        "{all:?}"
    );
    assert!(
        matches!(
            reason(&uncounted),
            Some(DeclarationError::Missing { attribute }) if attribute == "dialog.attribute/cardinality"
        ),
        "{all:?}"
    );
    assert!(
        matches!(
            reason(&doubled),
            Some(DeclarationError::Several { attribute }) if attribute == "dialog.attribute/type"
        ),
        "{all:?}"
    );
    assert!(
        matches!(reason(&unnamed), Some(DeclarationError::Identifier(said)) if said == "no relation"),
        "{all:?}"
    );
    assert!(
        matches!(reason(&forged), Some(DeclarationError::Forged)),
        "{all:?}"
    );
    assert_eq!(all.set_aside.len(), 5, "{all:?}");

    // Read by identifier, a declaration set aside is reported there too,
    // and by entity it says why.
    let doubled_read = local
        .attributes()
        .named(&identifier("peer/doubled")?, session)
        .await?;
    assert!(doubled_read.attributes.is_empty());
    assert!(matches!(
        doubled_read.set_aside.as_slice(),
        [aside] if aside.entity == doubled
            && matches!(aside.reason, DeclarationError::Several { .. })
    ));
    assert!(matches!(
        local.attributes().get(&coloured, session).await?,
        Some(Err(DeclarationError::Type(_)))
    ));

    // The branch still commits, and what it declares next reads.
    let next = attribute("note/next", Type::String)?;
    local
        .transaction()
        .declare(&next)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        local
            .attributes()
            .get(&Entity::from(next.clone()), session)
            .await?,
        Some(Ok(next))
    );
    Ok(())
}

#[dialog_common::test]
async fn it_declares_what_an_installed_rule_names_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    install_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_declares_what_an_installed_rule_names_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    install_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_lists_every_attribute_of_an_identifier_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    declare_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lists_every_attribute_of_an_identifier_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    declare_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_sets_aside_a_peer_declaration_that_is_no_attribute_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    peer_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peer_declaration_that_is_no_attribute_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_scenario(&session, &peer).await
}
