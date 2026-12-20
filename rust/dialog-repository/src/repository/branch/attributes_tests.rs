//! Attributes are stored on the branch (R54): an application declares one
//! through `Transaction::declare`, and `Branch::attributes` reads them
//! back by identifier, all types and cardinalities at once, or by entity.
//!
//! - declaring attributes stores them, and declaring them again changes
//!   nothing held; installing a rule declares nothing;
//! - two attributes over one identifier under two types are two
//!   declarations, both listed; an identifier under `dialog.` is refused
//!   at `declare`, `DeclarationError::Reserved`;
//! - an application's own write of `dialog.attribute/*`, plain or through
//!   `Update::record`, into the primary or `session:`, is refused,
//!   `ReservedRelation`, and writes nothing;
//! - a declaration withdrawn leaves nothing listed and nothing set aside;
//! - a peer's declaration that is no attribute (an unknown type word, no
//!   cardinality, two types, an identifier naming no relation or under
//!   `dialog.`, one missing a part or not hashing to its entity) is set
//!   aside and reported, a description that is not text is reported and
//!   its attribute stands, the branch
//!   still opens, and every other declaration and fact reads as before.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::declaration::{
    cardinality_attr, description_attr, identifier_attr, type_attr,
};
use dialog_query::attribute::{AttributeDescriptor, Declaration, DeclarationError, The};
use dialog_query::{AttributeStatement, Cardinality, DeductiveRule, Type};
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
        "deduce": { "with": { "text": { "the": "note/summary", "as": "text:" } } },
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

/// Declaring attributes stores them, once: declaring them again holds
/// what was held. Installing a rule declares nothing by itself.
async fn declare_once_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (_repo, branch) = seeded(session, peer, "main").await?;
    assert_eq!(
        branch.attributes().all(session).await?,
        Declared::default(),
        "nothing is declared before anything is declared"
    );
    branch
        .transaction()
        .assert(&deduction()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        branch.attributes().all(session).await?,
        Declared::default(),
        "installing a rule declares nothing"
    );

    let summary = AttributeDescriptor::new(
        "note/summary".parse()?,
        "A note's summary",
        Cardinality::One,
        Some(Type::String),
    );
    let level = attribute("note/level", Type::String)?.with_domain(vec![
        Value::String("low".into()),
        Value::String("high".into()),
    ]);
    let title = attribute("doc/title", Type::String)?;
    // Listed numbers read back as the declared type, though a list keys
    // every number in one band.
    let offset = attribute("note/offset", Type::SignedInt)?
        .with_domain(vec![Value::SignedInt(-1), Value::SignedInt(2)]);
    let score = attribute("note/score", Type::Float)?
        .with_domain(vec![Value::Float(1.0), Value::Float(2.5)]);
    let declare = || -> Result<_> {
        Ok(branch
            .transaction()
            .declare(&summary)?
            .declare(&level)?
            .declare(&title)?
            .declare(&offset)?
            .declare(&score)?)
    };
    declare()?.commit().publish().perform(session).await?;

    for declared in [&summary, &level, &title, &offset, &score] {
        let named = branch.attributes().named(declared.the(), session).await?;
        assert_eq!(
            named,
            Declared {
                attributes: vec![declared.clone()],
                set_aside: Vec::new(),
            }
        );
    }
    let all = branch.attributes().all(session).await?;
    assert_eq!(all.attributes.len(), 5, "{all:?}");
    let entity = Entity::from(title.clone());
    let before = held(&branch, session, &entity).await?;
    assert_eq!(before.len(), 3, "identifier, type and cardinality");

    // Declaring them again writes nothing: no revision is minted, and the
    // same entities and facts are held. Nor does withdrawing an attribute
    // never declared.
    let revision = branch.revision();
    declare()?.commit().publish().perform(session).await?;
    assert_eq!(branch.revision(), revision, "a held declaration is a no-op");
    assert_eq!(branch.attributes().all(session).await?, all);
    assert_eq!(held(&branch, session, &entity).await?, before);
    branch
        .transaction()
        .undeclare(&attribute("note/never", Type::String)?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        branch.revision(),
        revision,
        "withdrawing nothing is a no-op"
    );
    Ok(())
}

/// Declaring two attributes over one identifier lists both; each is found
/// by its entity; an application cannot write a declaration itself.
async fn declare_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (_repo, branch) = seeded(session, peer, "main").await?;
    let reserved = attribute("dialog.rule/source", Type::String)?;
    assert!(matches!(
        branch.transaction().declare(&reserved).err(),
        Some(DeclarationError::Reserved(said)) if said == "dialog.rule/source"
    ));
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

    let declared_before = branch
        .attributes()
        .named(&identifier("note/value")?, session)
        .await?;
    assert_eq!(declared_before.attributes.len(), 2, "{declared_before:?}");
    assert!(declared_before.attributes.contains(&text));
    assert!(declared_before.attributes.contains(&integer));
    assert!(declared_before.set_aside.is_empty());

    assert_eq!(
        branch
            .attributes()
            .get(&Entity::from(integer.clone()), session)
            .await?
            .map(|read| read.map(|decoded| decoded.attribute)),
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
    // nothing: a plain write, and one through `Update::record`, into the
    // primary and into `session:`, of an entity holding nothing and of one
    // holding a valid declaration.
    let target = Entity::from(attribute("note/forged", Type::String)?);
    let declared = Entity::from(text.clone());
    for of in [&target, &declared] {
        let before_facts = held(&branch, session, of).await?;
        for (the, is) in [
            (identifier_attr(), "note/forged"),
            (type_attr(), "integer:"),
            (cardinality_attr(), "many"),
            (description_attr(), "forged"),
        ] {
            let plain = AttributeStatement {
                the: the.to_string().parse()?,
                of: of.clone(),
                is: Value::String(is.into()),
                cardinality: Some(Cardinality::Many),
            };
            let recorded = |layer: Option<Entity>| Recording {
                layer,
                the: the.clone(),
                of: of.clone(),
                is: Value::String(is.into()),
            };
            let attempts = [
                ("plain", branch.transaction().assert(plain.clone())),
                (
                    "plain into session:",
                    branch
                        .transaction()
                        .assert(plain.at(crate::session_layer())),
                ),
                ("recorded", branch.transaction().assert(recorded(None))),
                (
                    "recorded into session:",
                    branch
                        .transaction()
                        .assert(recorded(Some(crate::session_layer()))),
                ),
            ];
            for (how, transaction) in attempts {
                let before = branch.revision();
                let committed = transaction.commit().publish().perform(session).await;
                assert!(
                    matches!(
                        &committed,
                        Err(crate::CommitError::Fact(
                            dialog_corpus::DialogCorpusError::ReservedRelation(said)
                        )) if *said == the.to_string()
                    ),
                    "{the} {how}: {committed:?}"
                );
                assert_eq!(branch.revision(), before, "{the} {how}: nothing is written");
            }
        }
        assert_eq!(
            held(&branch, session, of).await?,
            before_facts,
            "{of} is as it was"
        );
    }
    assert_eq!(branch.attributes().get(&target, session).await?, None);
    assert_eq!(
        branch
            .attributes()
            .named(&identifier("note/value")?, session)
            .await?,
        declared_before,
        "the declarations read as they did"
    );
    Ok(())
}

/// A declaration withdrawn is gone, its description and whatever a peer
/// wrote beside it with it: nothing is listed and nothing is set aside.
/// Of a declare and an undeclare in one transaction, the later wins.
async fn withdraw_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (repo, branch) = seeded(session, peer, "main").await?;
    let described = AttributeDescriptor::new(
        "note/title".parse()?,
        "A title",
        Cardinality::One,
        Some(Type::String),
    );
    branch
        .transaction()
        .declare(&described)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        branch.attributes().all(session).await?.attributes,
        vec![described.clone()]
    );
    let undescribed = attribute("note/title", Type::String)?;
    branch
        .transaction()
        .undeclare(&undescribed)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(branch.attributes().all(session).await?, Declared::default());
    assert!(
        held(&branch, session, &Entity::from(described))
            .await?
            .is_empty()
    );

    // Of a declare and an undeclare of one attribute in a transaction,
    // the later wins, in either order.
    let body = attribute("note/body", Type::String)?;
    branch
        .transaction()
        .declare(&body)?
        .undeclare(&body)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(branch.attributes().all(session).await?, Declared::default());
    branch
        .transaction()
        .undeclare(&body)?
        .declare(&body)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        branch.attributes().all(session).await?.attributes,
        vec![body.clone()]
    );
    branch
        .transaction()
        .declare(&body)?
        .undeclare(&body)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(branch.attributes().all(session).await?, Declared::default());

    // What a peer wrote beside a declaration (its type spelled as the
    // release before type entities spelled it) is withdrawn with it.
    let tagged = attribute("note/tag", Type::String)?;
    branch
        .transaction()
        .declare(&tagged)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    let mut changes = Changes::new();
    changes.associate(
        type_attr(),
        Entity::from(tagged.clone()),
        Value::String("Text".into()),
        Cardinality::Many,
    );
    let remote = repo.branch("remote").open().perform(session).await?;
    arrive(&remote, session, changes).await?;
    branch
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let branch = repo.branch("main").open().perform(session).await?;
    assert_eq!(
        held(&branch, session, &Entity::from(tagged.clone()))
            .await?
            .len(),
        4,
        "identifier, both spellings of the type, cardinality"
    );
    branch
        .transaction()
        .undeclare(&tagged)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(branch.attributes().all(session).await?, Declared::default());
    assert!(
        held(&branch, session, &Entity::from(tagged))
            .await?
            .is_empty()
    );
    Ok(())
}

/// A declaration leaves its entity holding exactly it: a later
/// description replaces an earlier one, a peer's other description is
/// withdrawn when the local one is declared again, and a declaration set
/// aside for a peer's extra type is repaired by declaring it again.
async fn redeclare_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let (repo, branch) = seeded(session, peer, "main").await?;
    let described = |description: &str| -> Result<AttributeDescriptor> {
        Ok(AttributeDescriptor::new(
            "note/title".parse()?,
            description,
            Cardinality::One,
            Some(Type::String),
        ))
    };
    let descriptions = |facts: &[dialog_corpus::Fact]| -> Vec<Value> {
        facts
            .iter()
            .filter(|fact| fact.the == description_attr())
            .map(|fact| fact.is.clone())
            .collect()
    };
    let title = Entity::from(described("")?);
    for description in ["A first", "B second"] {
        branch
            .transaction()
            .declare(&described(description)?)?
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    assert_eq!(
        branch
            .attributes()
            .get(&title, session)
            .await?
            .map(|read| read.map(|decoded| decoded.attribute)),
        Some(Ok(described("B second")?))
    );

    // A peer's description beside the local one, then the local declare
    // of the peer's: the entity holds that one alone.
    let mut changes = Changes::new();
    changes.associate(
        description_attr(),
        title.clone(),
        Value::String("C peer".into()),
        Cardinality::Many,
    );
    // A peer's extra type on another declaration, which sets it aside.
    let tag = attribute("note/tag", Type::String)?;
    let tag_entity = Entity::from(tag.clone());
    branch
        .transaction()
        .declare(&tag)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    changes.associate(
        type_attr(),
        tag_entity.clone(),
        Value::String("integer:".into()),
        Cardinality::Many,
    );
    let remote = repo.branch("remote").open().perform(session).await?;
    arrive(&remote, session, changes).await?;
    branch
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut held_descriptions = descriptions(&held(&branch, session, &title).await?);
    held_descriptions.sort_by_key(|value| format!("{value:?}"));
    assert_eq!(
        held_descriptions,
        vec![
            Value::String("B second".into()),
            Value::String("C peer".into())
        ]
    );
    assert!(matches!(
        branch.attributes().get(&tag_entity, session).await?,
        Some(Err(DeclarationError::Several { .. }))
    ));

    branch
        .transaction()
        .declare(&described("C peer")?)?
        .declare(&tag)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        descriptions(&held(&branch, session, &title).await?),
        vec![Value::String("C peer".into())]
    );
    assert_eq!(held(&branch, session, &tag_entity).await?.len(), 3);
    let all = branch.attributes().all(session).await?;
    assert!(all.set_aside.is_empty(), "{all:?}");
    assert!(all.attributes.contains(&tag) && all.attributes.contains(&described("C peer")?));

    // Declared again exactly, nothing is written.
    let revision = branch.revision();
    branch
        .transaction()
        .declare(&described("C peer")?)?
        .declare(&tag)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(branch.revision(), revision);
    Ok(())
}

/// A statement an embedder defines that writes a declaration's fact as
/// the engine's own (`Update::record`), into the primary or a layer.
struct Recording {
    layer: Option<Entity>,
    the: Relation,
    of: Entity,
    is: Value,
}

impl dialog_corpus::Statement for Recording {
    fn assert(self, update: &mut impl dialog_corpus::Update) {
        match self.layer {
            None => update.record(self.the, self.of, self.is, Cardinality::Many),
            Some(layer) => update.record_in(layer, self.the, self.of, self.is, Cardinality::Many),
        }
    }

    fn retract(self, update: &mut impl dialog_corpus::Update) {
        match self.layer {
            None => update.unrecord(self.the, self.of, self.is),
            Some(layer) => update.unrecord_in(layer, self.the, self.of, self.is),
        }
    }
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
    Declaration::of(&good)?.assert_into(&mut changes);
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
    Declaration::of(&attribute("peer/doubled", Type::String)?)?.assert_into(&mut changes);
    write(&mut changes, &doubled, type_attr(), "integer:");
    // An identifier that names no relation.
    let unnamed = Entity::from(attribute("peer/unnamed", Type::String)?);
    write(&mut changes, &unnamed, identifier_attr(), "no relation");
    write(&mut changes, &unnamed, type_attr(), "text:");
    write(&mut changes, &unnamed, cardinality_attr(), "one");
    // An identifier under `dialog.`, the engine's own.
    let engine = Entity::from(attribute("dialog.rule/source", Type::String)?);
    write(
        &mut changes,
        &engine,
        identifier_attr(),
        "dialog.rule/source",
    );
    write(&mut changes, &engine, type_attr(), "text:");
    write(&mut changes, &engine, cardinality_attr(), "one");
    // A description that is not text, and the type spelled as the release
    // before type entities spelled it beside its entity: the attribute
    // stands, the description is left out and reported.
    let described = attribute("peer/described", Type::String)?;
    let described_entity = Entity::from(described.clone());
    Declaration::of(&described)?.assert_into(&mut changes);
    write(&mut changes, &described_entity, type_attr(), "Text");
    changes.associate(
        description_attr(),
        described_entity.clone(),
        Value::UnsignedInt(7),
        Cardinality::One,
    );
    // A declaration missing a part: without its type it is another
    // attribute than the one its entity names.
    let partial = Entity::from(attribute("peer/partial", Type::String)?);
    write(&mut changes, &partial, identifier_attr(), "peer/partial");
    write(&mut changes, &partial, cardinality_attr(), "one");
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
    assert_eq!(
        all.attributes.len(),
        3,
        "the good, the described and the own: {all:?}"
    );
    assert!(all.attributes.contains(&good) && all.attributes.contains(&own));
    assert!(all.attributes.contains(&described));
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
        matches!(reason(&forged), Some(DeclarationError::Mismatch)),
        "{all:?}"
    );
    assert!(
        matches!(reason(&partial), Some(DeclarationError::Mismatch)),
        "{all:?}"
    );
    assert!(
        matches!(
            reason(&engine),
            Some(DeclarationError::Reserved(said)) if said == "dialog.rule/source"
        ),
        "{all:?}"
    );
    assert!(
        matches!(
            reason(&described_entity),
            Some(DeclarationError::NotText { attribute }) if attribute == "dialog.attribute/description"
        ),
        "{all:?}"
    );
    assert_eq!(all.set_aside.len(), 8, "{all:?}");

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
            .await?
            .map(|read| read.map(|decoded| decoded.attribute)),
        Some(Ok(next))
    );
    Ok(())
}

#[dialog_common::test]
async fn it_declares_an_attribute_once_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    declare_once_scenario(&session, &peer).await
}

/// [`declare_once_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_declares_an_attribute_once_on_a_volatile_branch` runs the same
/// scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_declares_an_attribute_once_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    declare_once_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_lists_every_attribute_of_an_identifier_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    declare_scenario(&session, &peer).await
}

/// [`declare_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_lists_every_attribute_of_an_identifier_on_a_volatile_branch` runs the same
/// scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lists_every_attribute_of_an_identifier_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    declare_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_withdraws_a_declaration_and_every_description_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    withdraw_scenario(&session, &peer).await
}

/// [`withdraw_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_withdraws_a_declaration_and_every_description_on_a_volatile_branch` runs the same
/// scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_a_declaration_and_every_description_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    withdraw_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_leaves_an_entity_holding_exactly_its_declaration_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    redeclare_scenario(&session, &peer).await
}

/// [`redeclare_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there
/// `it_leaves_an_entity_holding_exactly_its_declaration_on_a_volatile_branch`
/// runs the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_an_entity_holding_exactly_its_declaration_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    redeclare_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_sets_aside_a_peer_declaration_that_is_no_attribute_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    peer_scenario(&session, &peer).await
}

/// [`peer_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_sets_aside_a_peer_declaration_that_is_no_attribute_on_a_volatile_branch` runs the same
/// scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peer_declaration_that_is_no_attribute_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_scenario(&session, &peer).await
}
