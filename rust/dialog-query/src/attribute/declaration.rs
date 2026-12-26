//! An attribute's declaration, stored on the branch: the facts that say
//! an attribute exists, and the reading that turns them back into the
//! attribute.
//!
//! An attribute is an identifier, a type and a cardinality (R53, R54).
//! Its declaration is stored on the attribute's own entity,
//! `the:<reference>` ([`AttributeDescriptor::reference`]), under the
//! reserved `dialog.attribute/*` names
//! ([`ATTRIBUTE_STORAGE`](dialog_corpus::tree::ATTRIBUTE_STORAGE)):
//!
//! - `dialog.attribute/identifier`: the relation, `domain/name`, or a
//!   collection's domain and key kind, `domain/[symbol]` or
//!   `domain/[position]`, as text;
//! - `dialog.attribute/type`: the type's entity, `text:`, as text, when
//!   the attribute declares one (an attribute holding any type has none);
//! - `dialog.attribute/cardinality`: `one` or `many`, as text;
//! - `dialog.attribute/among`: the values the attribute lists, least
//!   first, as a list, when it lists any;
//! - `dialog.attribute/description`: what the attribute is, as text, when
//!   it says, written under cardinality one.
//!
//! An attribute whose claim is revoked keeps one more fact on its entity,
//! in place of its declaration:
//!
//! - `dialog.attribute/revoked`: the attribute's identifier, as text, the
//!   one `dialog.attribute/identifier` held. It is no part of a
//!   declaration and [`Declaration::read`] does not look at it. It says
//!   the claim was revoked (`Transaction::revoke`), which an attribute
//!   never declared does not say: the effects firing on that identifier
//!   are dormant while no declaration under it stands
//!   ([`revocation`] reads one).
//!
//! Everything but the description is part of the attribute's identity, so
//! one attribute's declaration is the same facts on the same entity
//! whoever writes it: declaring it again changes nothing. Two attributes
//! over one identifier under two types are two entities, and both are
//! read when the identifier is.
//!
//! The engine alone writes a declaration, as machinery, through
//! `Transaction::declare` in `dialog-repository`; an application's write
//! of any `dialog.attribute/*` name, plain or through `Update::record`, is
//! refused ([`is_reserved`]). A peer's facts arrive already written, so
//! [`Declaration::read`] trusts none of them: a declaration that does not
//! decode, or is not the attribute its entity names, is no attribute, and
//! says why ([`DeclarationError`]).

use std::collections::BTreeSet;

use crate::attribute::{AttributeDescriptor, The};
use crate::corpus::{CorpusRelation, Entity, Value};
use crate::proposition::Proposition;
use crate::rule::{DeductiveRule, InductiveRule};
use crate::schema::Cardinality;
use crate::types::Type;
use crate::{Update, the};
use dialog_corpus::Composite;
use dialog_corpus::tree::is_reserved;
use thiserror::Error;

/// `dialog.attribute/identifier`: the attribute's relation, or a
/// collection's domain and key kind, as text.
pub fn identifier_attr() -> CorpusRelation {
    the!("dialog.attribute/identifier").into()
}

/// `dialog.attribute/type`: the entity naming the attribute's type, as
/// text (`text:`).
pub fn type_attr() -> CorpusRelation {
    the!("dialog.attribute/type").into()
}

/// `dialog.attribute/cardinality`: `one` or `many`, as text.
pub fn cardinality_attr() -> CorpusRelation {
    the!("dialog.attribute/cardinality").into()
}

/// `dialog.attribute/among`: the values the attribute lists, least first,
/// as a list.
pub fn among_attr() -> CorpusRelation {
    the!("dialog.attribute/among").into()
}

/// `dialog.attribute/description`: what the attribute is, as text.
pub fn description_attr() -> CorpusRelation {
    the!("dialog.attribute/description").into()
}

/// `dialog.attribute/revoked`: the identifier of an attribute whose claim
/// was revoked, as text, on the attribute's entity. No part of the
/// declaration: it stands where the declaration stood, and declaring the
/// attribute again withdraws it.
pub fn revoked_attr() -> CorpusRelation {
    the!("dialog.attribute/revoked").into()
}

/// The identifier a `dialog.attribute/revoked` fact names, or why it
/// names none: a value that is not text ([`DeclarationError::NotText`]),
/// text that names no relation ([`DeclarationError::Identifier`]), or an
/// identifier under `dialog.` ([`DeclarationError::Reserved`]). A peer's
/// revocation arrives already written, so nothing of it is trusted: one
/// that names no identifier revokes nothing, and is set aside.
pub fn revocation(value: &Value) -> Result<The, DeclarationError> {
    let identifier = text(&revoked_attr(), value)?;
    let the: The = identifier
        .parse()
        .map_err(|_| DeclarationError::Identifier(identifier.clone()))?;
    let spelled = the.to_string();
    if spelled != identifier {
        return Err(DeclarationError::Identifier(identifier));
    }
    if is_reserved(&spelled) {
        return Err(DeclarationError::Reserved(spelled));
    }
    Ok(the)
}

/// The identifier an effect's trigger (`dialog.rule/trigger`) names, as a
/// revocation names it, or `None` where [`revocation`] would read no
/// identifier from the same text. Dispatch and `dialog.rule/dormant`
/// both compare a trigger with a revocation through this and
/// [`revocation`], one reading, so an effect is dormant exactly where it
/// is reported: a trigger spelled in a way no revocation is read as
/// (none an effect this release labels holds, but a peer's body might)
/// is never revoked.
pub fn trigger_identifier(trigger: &str) -> Option<String> {
    revocation(&Value::String(trigger.to_owned()))
        .ok()
        .map(|the| the.to_string())
}

/// An attribute's declaration: the `dialog.attribute/*` facts that store
/// it on its entity.
///
/// It is no statement an application asserts: the engine writes it as
/// machinery where an attribute is declared (`Transaction::declare`), and
/// a commit refuses the same facts written any other way.
/// [`assert_into`](Self::assert_into) and
/// [`retract_from`](Self::retract_from) write them into a batch, which is
/// how the engine builds that machinery and how a test writes what a peer
/// would.
///
/// ```no_run
/// # use dialog_query::attribute::{AttributeDescriptor, Declaration, Relation};
/// # use dialog_query::{Cardinality, Entity, Type};
/// # fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let relation: Relation = "note/title".parse()?;
/// let title = AttributeDescriptor::new(
///     relation,
///     "The note's title",
///     Cardinality::One,
///     Some(Type::String),
/// );
/// let declaration = Declaration::of(&title)?;
/// assert_eq!(declaration.entity(), &Entity::from(title));
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct Declaration {
    entity: Entity,
    identifier: String,
    facts: Vec<(CorpusRelation, Value)>,
    description: Option<Value>,
}

/// What [`Declaration::read`] reads of an entity: the attribute, and what
/// of the entity's facts it set aside without setting the attribute
/// aside (a description that is not text).
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedDeclaration {
    /// The attribute declared.
    pub attribute: AttributeDescriptor,
    /// The facts beside it that were not read, each with why.
    pub aside: Vec<DeclarationError>,
}

impl Declaration {
    /// The declaration of `attribute`. Its layer (`in:`) is no part of
    /// the attribute and is not stored.
    ///
    /// Refuses an attribute under `dialog.`, the engine's own
    /// ([`DeclarationError::Reserved`]), and one whose listed values do
    /// not make a list ([`DeclarationError::Among`]).
    pub fn of(attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        let identifier = attribute.the().to_string();
        if is_reserved(&identifier) {
            return Err(DeclarationError::Reserved(identifier));
        }
        let mut facts = Vec::with_capacity(4);
        facts.push((identifier_attr(), Value::String(identifier.clone())));
        if let Some(kind) = attribute.content_type() {
            facts.push((type_attr(), Value::String(kind.uri().into_owned())));
        }
        facts.push((
            cardinality_attr(),
            Value::String(attribute.cardinality().name().to_owned()),
        ));
        if !attribute.among().is_empty() {
            let list = Composite::tuple(attribute.among().iter().cloned())
                .map_err(|error| DeclarationError::Among(error.to_string()))?;
            facts.push((among_attr(), Value::Composite(list)));
        }
        let description = (!attribute.description().is_empty())
            .then(|| Value::String(attribute.description().to_owned()));
        Ok(Declaration {
            entity: Entity::from(attribute.clone()),
            identifier,
            facts,
            description,
        })
    }

    /// The attribute's entity, `the:<reference>`, the declaration is
    /// stored on.
    pub fn entity(&self) -> &Entity {
        &self.entity
    }

    /// The attribute's identifier, as `dialog.attribute/identifier` holds
    /// it: what an effect's trigger names (`dialog.rule/trigger`).
    pub fn identifier(&self) -> &str {
        &self.identifier
    }

    /// The declaration's identity facts, each its attribute and value:
    /// stored under cardinality many.
    pub fn facts(&self) -> &[(CorpusRelation, Value)] {
        &self.facts
    }

    /// The declaration's description, when it has one: stored under
    /// cardinality one.
    pub fn description(&self) -> Option<&Value> {
        self.description.as_ref()
    }

    /// Write the declaration's facts into `update`, as ordinary writes:
    /// its identity facts under cardinality many, its description, when
    /// it has one, under cardinality one.
    pub fn assert_into(&self, update: &mut impl Update) {
        for (the, is) in &self.facts {
            update.associate(
                the.clone(),
                self.entity.clone(),
                is.clone(),
                Cardinality::Many,
            );
        }
        if let Some(description) = &self.description {
            update.associate(
                description_attr(),
                self.entity.clone(),
                description.clone(),
                Cardinality::One,
            );
        }
    }

    /// Retract the declaration's identity facts from `update`, as
    /// ordinary writes. Its description is not among them: withdrawing a
    /// declaration withdraws every description held on its entity, which
    /// only a reader of the branch knows.
    pub fn retract_from(&self, update: &mut impl Update) {
        for (the, is) in &self.facts {
            update.dissociate(the.clone(), self.entity.clone(), is.clone());
        }
    }

    /// The attribute the `dialog.attribute/*` facts stored on `entity`
    /// declare, each fact its attribute and value; facts of any other
    /// attribute are not looked at.
    ///
    /// Trusts nothing it reads: an identifier that does not parse or is
    /// under `dialog.`, a type word that names no type, a missing
    /// cardinality or one that is neither `one` nor `many`, two values
    /// where one is expected, or a declaration that is not the attribute
    /// `entity` names is no attribute, and the error says which. Two type
    /// words naming one type are one type. Listed values are read as the
    /// declared type, as a list keeps numbers in one band. Under no
    /// declared type, a listed number may read back in another number
    /// form of the same value (the integer `2` as the natural `2`, the
    /// float `3.0` as the natural `3`): the same number to the attribute's
    /// identity and to a pick ranking by the list. Two
    /// descriptions, which concurrent writers leave, are read as the least
    /// of them; a description that is not text is left out and reported
    /// in [`DecodedDeclaration::aside`], and the attribute stands.
    pub fn read<'a, I>(entity: &Entity, facts: I) -> Result<DecodedDeclaration, DeclarationError>
    where
        I: IntoIterator<Item = (&'a CorpusRelation, &'a Value)>,
    {
        let (identifier, kind, cardinality, among) = (
            identifier_attr(),
            type_attr(),
            cardinality_attr(),
            among_attr(),
        );
        let description_relation = description_attr();
        let mut identifiers = BTreeSet::new();
        let mut kinds = BTreeSet::new();
        let mut cardinalities = BTreeSet::new();
        let mut lists = Vec::new();
        let mut descriptions = BTreeSet::new();
        let mut aside = Vec::new();
        for (the, value) in facts {
            if *the == identifier {
                identifiers.insert(text(the, value)?);
            } else if *the == kind {
                let word = text(the, value)?;
                let named = Type::named(&word).ok_or(DeclarationError::Type(word))?;
                kinds.insert(named.uri().into_owned());
            } else if *the == cardinality {
                cardinalities.insert(text(the, value)?);
            } else if *the == among {
                if !lists.contains(value) {
                    lists.push(value.clone());
                }
            } else if *the == description_relation {
                match text(the, value) {
                    Ok(description) => {
                        descriptions.insert(description);
                    }
                    Err(why) => {
                        if !aside.contains(&why) {
                            aside.push(why);
                        }
                    }
                }
            }
        }
        let the = one(&identifier, identifiers)?.ok_or(DeclarationError::Missing {
            attribute: identifier.to_string(),
        })?;
        let the: The = the
            .parse()
            .map_err(|_| DeclarationError::Identifier(the.clone()))?;
        let spelled = the.to_string();
        if is_reserved(&spelled) {
            return Err(DeclarationError::Reserved(spelled));
        }
        let content_type = one(&kind, kinds)?.and_then(|word| Type::named(&word));
        let cardinality = match one(&cardinality, cardinalities)?.as_deref() {
            None => {
                return Err(DeclarationError::Missing {
                    attribute: cardinality.to_string(),
                });
            }
            Some("one") => Cardinality::One,
            Some("many") => Cardinality::Many,
            Some(other) => return Err(DeclarationError::Cardinality(other.to_owned())),
        };
        let listed = match lists.len() {
            0 => Vec::new(),
            1 => match &lists[0] {
                Value::Composite(list) if list.is_tuple() => list
                    .items()
                    .map(|value| match content_type {
                        Some(kind) => cast(value, kind),
                        None => value,
                    })
                    .collect(),
                _ => return Err(DeclarationError::Among("not a list".to_owned())),
            },
            _ => {
                return Err(DeclarationError::Several {
                    attribute: among.to_string(),
                });
            }
        };
        let description = descriptions.into_iter().next().unwrap_or_default();
        let attribute = AttributeDescriptor::over(the, description, cardinality, content_type)
            .with_domain(listed);
        if Entity::from(attribute.clone()) != *entity {
            return Err(DeclarationError::Mismatch);
        }
        Ok(DecodedDeclaration { attribute, aside })
    }

    /// The declarations of every attribute `rule` names: each field of
    /// the concept it concludes, and each field of a concept its body
    /// reads, `when` and `unless` alike. An attribute under `dialog.` is
    /// the engine's own, and has none. A premise reading a relation
    /// directly names no type, so declares nothing. Installing a rule
    /// declares nothing by itself: this is what an upgrade declaring the
    /// attributes of the rules a branch holds writes.
    pub fn of_deductive(rule: &DeductiveRule) -> Vec<Declaration> {
        let descriptor = rule.descriptor();
        let head = rule
            .conclusion()
            .with()
            .iter()
            .map(|(_, field)| field.descriptor());
        named(head, descriptor.when.iter().chain(descriptor.unless.iter()))
    }

    /// The declarations of every attribute `rule` names: each attribute
    /// it writes, and each field of a concept its body reads, `when` and
    /// `unless` alike (see [`of_deductive`](Self::of_deductive)).
    pub fn of_inductive(rule: &InductiveRule) -> Vec<Declaration> {
        let descriptor = rule.descriptor().induce;
        let writes = rule.writes();
        let head = writes
            .assert
            .iter()
            .chain(writes.retract.iter())
            .map(|write| &write.attribute);
        named(head, descriptor.when.iter().chain(descriptor.unless.iter()))
    }
}

/// `value`, a listed value read back from a list, as `kind`: a list keys
/// every number in one band, so a signed integer or a float may read back
/// as another number type that is the same number.
fn cast(value: Value, kind: Type) -> Value {
    let value = value.conform(kind);
    match (value, kind.storage()) {
        (Value::UnsignedInt(natural), Type::Float) if (natural as f64) as u128 == natural => {
            Value::Float(natural as f64)
        }
        (Value::SignedInt(integer), Type::Float) if (integer as f64) as i128 == integer => {
            Value::Float(integer as f64)
        }
        (value, _) => value,
    }
}

/// The declarations of the attributes `head` writes and `body` reads
/// through a concept, each once, in the order first named. An attribute
/// under `dialog.` has none.
fn named<'a>(
    head: impl Iterator<Item = &'a AttributeDescriptor>,
    body: impl Iterator<Item = &'a Proposition>,
) -> Vec<Declaration> {
    let read = body.flat_map(|proposition| match proposition {
        Proposition::Concept(query) => query
            .predicate
            .with()
            .iter()
            .map(|(_, field)| field.descriptor())
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    });
    let mut declared: Vec<Declaration> = Vec::new();
    for attribute in head.chain(read) {
        let Ok(declaration) = Declaration::of(attribute) else {
            continue;
        };
        if declared
            .iter()
            .all(|held| held.entity != declaration.entity)
        {
            declared.push(declaration);
        }
    }
    declared
}

/// A declaration's text value, or why it is none.
fn text(the: &CorpusRelation, value: &Value) -> Result<String, DeclarationError> {
    match value {
        Value::String(text) => Ok(text.clone()),
        _ => Err(DeclarationError::NotText {
            attribute: the.to_string(),
        }),
    }
}

/// The one value of `values`, none, or [`DeclarationError::Several`].
fn one(the: &CorpusRelation, values: BTreeSet<String>) -> Result<Option<String>, DeclarationError> {
    if values.len() > 1 {
        return Err(DeclarationError::Several {
            attribute: the.to_string(),
        });
    }
    Ok(values.into_iter().next())
}

/// Why the `dialog.attribute/*` facts on an entity declare no attribute,
/// or why one of them was left out of the attribute they declare.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DeclarationError {
    /// A fact the declaration needs is not there.
    #[error("the declaration has no {attribute}")]
    Missing {
        /// The attribute missing.
        attribute: String,
    },
    /// Two values where the declaration holds one.
    #[error("the declaration holds more than one {attribute}")]
    Several {
        /// The attribute holding several.
        attribute: String,
    },
    /// A value that should be text is not. Of the description, the
    /// attribute stands without it.
    #[error("the declaration's {attribute} is not text")]
    NotText {
        /// The attribute whose value is not text.
        attribute: String,
    },
    /// The identifier names no relation and no collection.
    #[error("the declaration's identifier `{0}` names no relation")]
    Identifier(String),
    /// The identifier is under `dialog.`, the engine's own: no attribute
    /// is declared there.
    #[error("the identifier `{0}` is under `dialog.`, which only the engine writes")]
    Reserved(String),
    /// The type word names no type.
    #[error("the declaration's type `{0}` names no type")]
    Type(String),
    /// The cardinality is neither `one` nor `many`.
    #[error("the declaration's cardinality `{0}` is neither `one` nor `many`")]
    Cardinality(String),
    /// The listed values are not a list.
    #[error("the declaration's listed values are no list: {0}")]
    Among(String),
    /// What the entity holds decodes, but is not the attribute the entity
    /// names: a part missing (an attribute without its type, say, is
    /// another attribute) or a part altered.
    #[error(
        "what the entity holds is not the attribute it names: a part of the declaration is \
         missing or altered"
    )]
    Mismatch,
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{
        Declaration, DeclarationError, cardinality_attr, identifier_attr, revocation,
        trigger_identifier, type_attr,
    };
    use crate::attribute::{AttributeDescriptor, Keyed, The};
    use crate::corpus::{CorpusRelation, Entity, Value};
    use crate::schema::Cardinality;
    use crate::types::Type;
    use dialog_corpus::{Changes, Symbol};

    /// The facts `declaration` stores, as a reader finds them.
    fn stored(declaration: &Declaration) -> Vec<(CorpusRelation, Value)> {
        let mut changes = Changes::new();
        declaration.assert_into(&mut changes);
        changes
            .iter()
            .map(|(_, the, change)| (the.clone(), change.value().clone()))
            .collect()
    }

    fn read(
        entity: &Entity,
        facts: &[(CorpusRelation, Value)],
    ) -> Result<AttributeDescriptor, DeclarationError> {
        Declaration::read(entity, facts.iter().map(|(the, is)| (the, is)))
            .map(|decoded| decoded.attribute)
    }

    /// A revocation names an identifier, as a declaration stores it; one
    /// that names none says why, and revokes nothing.
    #[dialog_common::test]
    fn it_reads_a_revocation_and_sets_aside_one_naming_no_identifier() -> anyhow::Result<()> {
        let title = AttributeDescriptor::new(
            "note/title".parse()?,
            "",
            Cardinality::One,
            Some(Type::String),
        );
        let declaration = Declaration::of(&title)?;
        assert_eq!(declaration.identifier(), "note/title");
        assert_eq!(
            revocation(&Value::String(declaration.identifier().to_owned()))?,
            "note/title".parse::<The>()?
        );
        assert!(matches!(
            revocation(&Value::UnsignedInt(1)),
            Err(DeclarationError::NotText { attribute }) if attribute == "dialog.attribute/revoked"
        ));
        assert!(matches!(
            revocation(&Value::String("no relation".into())),
            Err(DeclarationError::Identifier(said)) if said == "no relation"
        ));
        assert!(matches!(
            revocation(&Value::String("dialog.rule/on".into())),
            Err(DeclarationError::Reserved(said)) if said == "dialog.rule/on"
        ));
        Ok(())
    }

    /// A trigger is read as a revocation is: the same text names the
    /// same identifier on both sides, or none on both, so an effect is
    /// dormant at dispatch exactly where `dialog.rule/dormant` reports it.
    #[dialog_common::test]
    fn it_reads_a_trigger_as_a_revocation_is_read() {
        for text in [
            "note/title",
            "app.todo/toggle",
            "note/[symbol]",
            "note/[position]",
            "no relation",
            "notitle",
            " note/title",
            "note/title ",
            "Note/Title",
            "note//title",
            "dialog.rule/on",
            "",
        ] {
            let read = revocation(&Value::String(text.to_owned()))
                .ok()
                .map(|the| the.to_string());
            assert_eq!(trigger_identifier(text), read, "{text:?}");
            if let Some(identifier) = &read {
                assert_eq!(identifier, text, "an identifier read is spelled as written");
            }
        }
    }

    #[dialog_common::test]
    fn it_reads_back_every_attribute_it_stores() -> anyhow::Result<()> {
        let attributes = [
            AttributeDescriptor::new(
                "note/title".parse()?,
                "The title",
                Cardinality::One,
                Some(Type::String),
            ),
            AttributeDescriptor::new("note/tag".parse()?, "", Cardinality::Many, None),
            AttributeDescriptor::new(
                "note/level".parse()?,
                "",
                Cardinality::One,
                Some(Type::String),
            )
            .with_domain(vec![
                Value::String("low".into()),
                Value::String("high".into()),
            ]),
            AttributeDescriptor::new(
                "note/rank".parse()?,
                "",
                Cardinality::One,
                Some(Type::UnsignedInt),
            )
            .with_domain(vec![Value::UnsignedInt(3), Value::UnsignedInt(1)]),
            AttributeDescriptor::new(
                "note/offset".parse()?,
                "",
                Cardinality::One,
                Some(Type::SignedInt),
            )
            .with_domain(vec![Value::SignedInt(-1), Value::SignedInt(2)]),
            AttributeDescriptor::new(
                "note/score".parse()?,
                "",
                Cardinality::One,
                Some(Type::Float),
            )
            .with_domain(vec![Value::Float(1.0), Value::Float(2.5)]),
            AttributeDescriptor::over(
                The::collection("note.tags".parse::<Symbol>()?, Keyed::Dictionary),
                "",
                Cardinality::One,
                Some(Type::Boolean),
            ),
        ];
        for attribute in attributes {
            let declaration = Declaration::of(&attribute)?;
            let facts = stored(&declaration);
            let read = read(declaration.entity(), &facts)?;
            assert_eq!(read, attribute);
        }
        Ok(())
    }

    /// Under no type, a listed number may read back in another number
    /// form of the same value: the declaration still reads as its own
    /// attribute, and each listed value is the same number.
    #[dialog_common::test]
    fn it_reads_untyped_listed_numbers_as_the_same_numbers() -> anyhow::Result<()> {
        let listed = vec![
            Value::SignedInt(2),
            Value::Float(3.0),
            Value::SignedInt(-4),
            Value::Float(2.5),
        ];
        let any = AttributeDescriptor::new("note/any".parse()?, "", Cardinality::One, None)
            .with_domain(listed.clone());
        let declaration = Declaration::of(&any)?;
        let read = read(declaration.entity(), &stored(&declaration))?;
        assert_eq!(Entity::from(read.clone()), Entity::from(any));
        assert_eq!(read.among().len(), listed.len());
        for (read, listed) in read.among().iter().zip(&listed) {
            assert_eq!(read.reference(), listed.reference(), "{read:?} {listed:?}");
        }
        Ok(())
    }

    /// An untyped attribute listing floats, some whole, keeps its list
    /// through its serde form, in JSON and in dag-cbor (what a rule body
    /// is stored as).
    #[dialog_common::test]
    fn it_keeps_an_untyped_float_list_through_serde() -> anyhow::Result<()> {
        let listed = vec![Value::Float(0.5), Value::Float(1.0)];
        let floats = AttributeDescriptor::new("note/score".parse()?, "", Cardinality::One, None)
            .with_domain(listed.clone());
        let json: AttributeDescriptor = serde_json::from_str(&serde_json::to_string(&floats)?)?;
        assert_eq!(json.among(), listed.as_slice());
        let cbor: AttributeDescriptor =
            serde_ipld_dagcbor::from_slice(&serde_ipld_dagcbor::to_vec(&floats)?)?;
        assert_eq!(cbor.among(), listed.as_slice());
        Ok(())
    }

    #[dialog_common::test]
    fn it_declares_no_attribute_under_dialog() -> anyhow::Result<()> {
        let reserved = AttributeDescriptor::new(
            "dialog.rule/source".parse()?,
            "",
            Cardinality::One,
            Some(Type::String),
        );
        assert!(matches!(
            Declaration::of(&reserved),
            Err(DeclarationError::Reserved(said)) if said == "dialog.rule/source"
        ));
        // As a peer would write it.
        let entity = Entity::from(reserved.clone());
        let facts = vec![
            (
                identifier_attr(),
                Value::String("dialog.rule/source".into()),
            ),
            (type_attr(), Value::String("text:".into())),
            (cardinality_attr(), Value::String("one".into())),
        ];
        assert!(matches!(
            read(&entity, &facts),
            Err(DeclarationError::Reserved(said)) if said == "dialog.rule/source"
        ));
        Ok(())
    }

    #[dialog_common::test]
    fn it_keeps_an_attribute_beside_a_description_that_is_not_text() -> anyhow::Result<()> {
        let attribute = AttributeDescriptor::new(
            "note/title".parse()?,
            "",
            Cardinality::One,
            Some(Type::String),
        );
        let declaration = Declaration::of(&attribute)?;
        let mut facts = stored(&declaration);
        // The type as the release before type entities spelled it, beside
        // its entity: one type.
        facts.push((type_attr(), Value::String("Text".into())));
        facts.push((super::description_attr(), Value::UnsignedInt(7)));
        let decoded = Declaration::read(
            declaration.entity(),
            facts.iter().map(|(the, is)| (the, is)),
        )?;
        assert_eq!(decoded.attribute, attribute);
        assert!(matches!(
            decoded.aside.as_slice(),
            [DeclarationError::NotText { attribute }] if attribute == "dialog.attribute/description"
        ));
        Ok(())
    }

    #[dialog_common::test]
    fn it_declares_each_attribute_a_rule_names_once() -> anyhow::Result<()> {
        let deduction: crate::DeductiveRule = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "text": { "the": "note/summary", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "text" } }
                }
            }]
        }))?;
        let induction: crate::InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "text": { "the": "doc/seen", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "text" } }
                }
            }]
        }))?;
        let text = |relation: &str| -> anyhow::Result<Entity> {
            Ok(Entity::from(AttributeDescriptor::new(
                relation.parse()?,
                "",
                Cardinality::One,
                Some(Type::String),
            )))
        };
        let entities = |declarations: Vec<Declaration>| -> Vec<Entity> {
            declarations.iter().map(|it| it.entity().clone()).collect()
        };
        assert_eq!(
            entities(Declaration::of_deductive(&deduction)),
            vec![text("note/summary")?, text("doc/title")?]
        );
        assert_eq!(
            entities(Declaration::of_inductive(&induction)),
            vec![text("doc/seen")?, text("doc/title")?]
        );
        Ok(())
    }

    #[dialog_common::test]
    fn it_reads_no_attribute_from_a_declaration_that_does_not_decode() -> anyhow::Result<()> {
        let attribute = AttributeDescriptor::new(
            "note/title".parse()?,
            "",
            Cardinality::One,
            Some(Type::String),
        );
        let declaration = Declaration::of(&attribute)?;
        let entity = declaration.entity().clone();
        let facts = stored(&declaration);
        let without = |the: CorpusRelation| -> Vec<_> {
            facts.iter().filter(|(at, _)| *at != the).cloned().collect()
        };
        let with = |the: CorpusRelation, is: &str| -> Vec<_> {
            let mut held = without(the.clone());
            held.push((the, Value::String(is.into())));
            held
        };
        let beside = |the: CorpusRelation, is: &str| -> Vec<_> {
            let mut held = facts.clone();
            held.push((the, Value::String(is.into())));
            held
        };
        assert!(matches!(
            read(&entity, &with(type_attr(), "colour:")),
            Err(DeclarationError::Type(word)) if word == "colour:"
        ));
        assert!(matches!(
            read(&entity, &without(cardinality_attr())),
            Err(DeclarationError::Missing { attribute }) if attribute == "dialog.attribute/cardinality"
        ));
        assert!(matches!(
            read(&entity, &with(cardinality_attr(), "few")),
            Err(DeclarationError::Cardinality(word)) if word == "few"
        ));
        assert!(matches!(
            read(&entity, &beside(type_attr(), "integer:")),
            Err(DeclarationError::Several { attribute }) if attribute == "dialog.attribute/type"
        ));
        assert!(matches!(
            read(&entity, &with(identifier_attr(), "no relation")),
            Err(DeclarationError::Identifier(said)) if said == "no relation"
        ));
        assert!(matches!(
            read(&entity, &with(type_attr(), "integer:")),
            Err(DeclarationError::Mismatch)
        ));
        Ok(())
    }
}
