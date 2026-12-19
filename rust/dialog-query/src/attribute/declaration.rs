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
//! Everything but the description is part of the attribute's identity, so
//! one attribute's declaration is the same facts on the same entity
//! whoever writes it: declaring it again changes nothing. Two attributes
//! over one identifier under two types are two entities, and both are
//! read when the identifier is.
//!
//! The engine writes a declaration ([`Update::record`]); no application
//! does ([`is_reserved`](dialog_corpus::tree::is_reserved)). A peer's
//! facts arrive already written, so [`Declaration::read`] trusts none of
//! them: a declaration that does not decode, or does not hash to the
//! entity it is stored on, is no attribute, and says why
//! ([`DeclarationError`]).

use std::collections::BTreeSet;

use crate::attribute::{AttributeDescriptor, The};
use crate::corpus::{CorpusRelation, Entity, Value};
use crate::proposition::Proposition;
use crate::rule::{DeductiveRule, InductiveRule};
use crate::schema::Cardinality;
use crate::types::Type;
use crate::{Statement, Update, the};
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

/// An attribute's declaration: as a [`Statement`], the
/// `dialog.attribute/*` facts that store it on its entity, written as the
/// engine's own ([`Update::record`]).
///
/// Asserting it twice writes the same facts. Retracting it withdraws them,
/// its description among them.
///
/// ```no_run
/// # use dialog_query::attribute::{AttributeDescriptor, Declaration};
/// # use dialog_query::{Cardinality, Changes, Type};
/// # fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let title = AttributeDescriptor::new(
///     "note/title".parse()?,
///     "The note's title",
///     Cardinality::One,
///     Some(Type::String),
/// );
/// let mut changes = Changes::new();
/// changes.assert(Declaration::of(&title)?);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, PartialEq)]
pub struct Declaration {
    entity: Entity,
    facts: Vec<(CorpusRelation, Value)>,
    description: Option<Value>,
}

impl Declaration {
    /// The declaration of `attribute`. Its layer (`in:`) is no part of
    /// the attribute and is not stored.
    ///
    /// Fails only for an attribute whose listed values do not make a list
    /// ([`DeclarationError::Among`]).
    pub fn of(attribute: &AttributeDescriptor) -> Result<Self, DeclarationError> {
        let mut facts = Vec::with_capacity(4);
        facts.push((
            identifier_attr(),
            Value::String(attribute.the().to_string()),
        ));
        if let Some(kind) = attribute.content_type() {
            facts.push((type_attr(), Value::String(kind.uri().to_owned())));
        }
        facts.push((
            cardinality_attr(),
            Value::String(attribute.cardinality().name().to_owned()),
        ));
        if !attribute.among().is_empty() {
            let list = Composite::list(attribute.among().iter().cloned())
                .map_err(|error| DeclarationError::Among(error.to_string()))?;
            facts.push((among_attr(), Value::Composite(list)));
        }
        let description = (!attribute.description().is_empty())
            .then(|| Value::String(attribute.description().to_owned()));
        Ok(Declaration {
            entity: Entity::from(attribute.clone()),
            facts,
            description,
        })
    }

    /// The attribute's entity, `the:<reference>`, the declaration is
    /// stored on.
    pub fn entity(&self) -> &Entity {
        &self.entity
    }

    /// The attribute the `dialog.attribute/*` facts stored on `entity`
    /// declare, each fact its attribute and value; facts of any other
    /// attribute are not looked at.
    ///
    /// Trusts nothing it reads: an identifier that does not parse, a
    /// type word that names no type, a missing cardinality or one that is
    /// neither `one` nor `many`, two values where one is expected, or a
    /// declaration that does not hash to `entity`, is no attribute, and
    /// the error says which. Two descriptions, which concurrent writers
    /// leave, are read as the least of them.
    pub fn read<'a, I>(entity: &Entity, facts: I) -> Result<AttributeDescriptor, DeclarationError>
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
        for (the, value) in facts {
            if *the == identifier {
                identifiers.insert(text(the, value)?);
            } else if *the == kind {
                kinds.insert(text(the, value)?);
            } else if *the == cardinality {
                cardinalities.insert(text(the, value)?);
            } else if *the == among {
                if !lists.contains(value) {
                    lists.push(value.clone());
                }
            } else if *the == description_relation {
                descriptions.insert(text(the, value)?);
            }
        }
        let the = one(&identifier, identifiers)?.ok_or(DeclarationError::Missing {
            attribute: identifier.to_string(),
        })?;
        let the: The = the
            .parse()
            .map_err(|_| DeclarationError::Identifier(the.clone()))?;
        let content_type = match one(&kind, kinds)? {
            None => None,
            Some(word) => Some(Type::named(&word).ok_or(DeclarationError::Type(word))?),
        };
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
                Value::Composite(list) if list.is_list() => list.items().collect(),
                _ => return Err(DeclarationError::Among("not a list".to_owned())),
            },
            _ => {
                return Err(DeclarationError::Several {
                    attribute: among.to_string(),
                });
            }
        };
        let description = descriptions.into_iter().next().unwrap_or_default();
        let declared = AttributeDescriptor::over(the, description, cardinality, content_type)
            .with_domain(listed);
        if Entity::from(declared.clone()) != *entity {
            return Err(DeclarationError::Forged);
        }
        Ok(declared)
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

/// The declarations of the attributes `head` writes and `body` reads
/// through a concept, each once, in the order first named.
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
        if is_reserved(&attribute.the().to_string()) {
            continue;
        }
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

impl Statement for Declaration {
    fn assert(self, update: &mut impl Update) {
        for (the, is) in self.facts {
            update.record(the, self.entity.clone(), is, Cardinality::Many);
        }
        if let Some(description) = self.description {
            update.record(
                description_attr(),
                self.entity,
                description,
                Cardinality::One,
            );
        }
    }

    fn retract(self, update: &mut impl Update) {
        for (the, is) in self.facts {
            update.unrecord(the, self.entity.clone(), is);
        }
        if let Some(description) = self.description {
            update.unrecord(description_attr(), self.entity, description);
        }
    }
}

impl Statement for &Declaration {
    fn assert(self, update: &mut impl Update) {
        self.clone().assert(update);
    }

    fn retract(self, update: &mut impl Update) {
        self.clone().retract(update);
    }
}

/// Why the `dialog.attribute/*` facts on an entity declare no attribute.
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
    /// A value that should be text is not.
    #[error("the declaration's {attribute} is not text")]
    NotText {
        /// The attribute whose value is not text.
        attribute: String,
    },
    /// The identifier names no relation and no collection.
    #[error("the declaration's identifier `{0}` names no relation")]
    Identifier(String),
    /// The type word names no type.
    #[error("the declaration's type `{0}` names no type")]
    Type(String),
    /// The cardinality is neither `one` nor `many`.
    #[error("the declaration's cardinality `{0}` is neither `one` nor `many`")]
    Cardinality(String),
    /// The listed values are not a list.
    #[error("the declaration's listed values are no list: {0}")]
    Among(String),
    /// The declaration does not hash to the entity it is stored on.
    #[error("the declaration does not hash to the entity it is stored on")]
    Forged,
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Declaration, DeclarationError, cardinality_attr, identifier_attr, type_attr};
    use crate::attribute::{AttributeDescriptor, Keyed, The};
    use crate::corpus::{CorpusRelation, Entity, Value};
    use crate::schema::Cardinality;
    use crate::types::Type;
    use dialog_corpus::{Changes, Symbol};

    /// The facts `declaration` stores, as a reader finds them.
    fn stored(declaration: &Declaration) -> Vec<(CorpusRelation, Value)> {
        let mut changes = Changes::new();
        changes.assert(declaration);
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
            Err(DeclarationError::Forged)
        ));
        Ok(())
    }
}
