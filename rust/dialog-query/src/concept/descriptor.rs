/// Named attribute collections for concept descriptors.
mod named_attributes;
pub(crate) use named_attributes::serialize_field;
pub use named_attributes::{ConceptFieldDescriptor, NamedAttributes};

use std::iter;

use crate::Binding;
use crate::Predicate;
use crate::attribute::{AttributeDescriptor, Attribution, The};
use crate::concept::query::ConceptQuery;
use crate::concept::{Concept, Conclusion};
use crate::error::TypeError;
use crate::query::{Application, Restriction};
use crate::selection::{Match, Part, Scanned, Selection};
use crate::stated;
use crate::statement::Retraction;
use crate::term::Term;
use crate::type_system::{ConceptRef, Primitive, Type as Kind};
use crate::types::Any;
use crate::types::Scalar;
use crate::{
    Cardinality, Entity, EvaluationError, Field, Parameters, Proposition, Requirement, Schema,
    Statement, Type, Value,
};
use dialog_corpus::Update;

use crate::concept::query::adornment::Adornment;
use crate::identity::{self, CONCEPT, field};
use crate::memo::Memo;
use crate::planner::Conjunction;
use crate::rule::DeductiveRule;
use dialog_corpus::identity::SYMBOL;
use futures_util::{TryStreamExt, future};
use merkle_reference::{Reference, Type as ReferenceType};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Not;
#[cfg(test)]
use std::sync::Weak;
use std::sync::{Arc, RwLock};

/// A concept descriptor: a named set of attribute descriptors that together
/// describe an entity type. Concepts are similar to tables in relational
/// databases but are more flexible as they can be derived from rules rather
/// than just stored directly.
///
/// Concepts are identified by a blake3 hash of their attribute set, encoded
/// as a URI in the format `concept:{hash}`.
///
/// Serializes to the formal notation:
/// ```json
/// { "description": "...", "with": { "field-name": { "the": "domain/name", ... } } }
/// ```
///
/// Field-name keys follow the kebab-case convention used elsewhere in the
/// formal notation; Rust field names are normalized on derive (e.g. a
/// `display_name`, `displayName`, or `DisplayName` field all serialize as
/// `"display-name"`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConceptDescriptor {
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    /// All of the concept's attributes, required and optional alike.
    /// Optionality is carried per-attribute by
    /// [`AttributeDescriptor::is_optional`] (serialized as
    /// `"optional": true` on the wire), so there is no separate
    /// `maybe` block. An optional attribute is emitted into the rule
    /// body as a set-widened `AttributeQuery`: a missing fact yields
    /// a fallback row with the slot bound to
    /// [`Binding::Absent`](crate::Binding) rather than dropping the
    /// row. A concept must still declare at least one *required*
    /// attribute.
    with: NamedAttributes,
    /// The concept's identity, computed on first use. Hashing every
    /// attribute is not free, and rule dispatch, analysis and checking
    /// all ask for it on every query; the attributes never change once
    /// the descriptor is built, so neither does the identity.
    #[serde(skip)]
    identity: Memo<(Reference, Entity)>,
    /// The concept's implicit rule -- matching an entity that carries
    /// every required attribute -- analyzed on first use. It depends
    /// only on the attributes, and every query assembling rules for the
    /// concept needs it.
    #[serde(skip)]
    implicit: Memo<Arc<DeductiveRule>>,
    /// The implicit rule's plan for each calling pattern, planned on
    /// first use. Planning is most of what a warm query over a small
    /// branch costs, and a plan is a function of the rule and the
    /// adornment alone. Kept here rather than in a shared cache because
    /// the rule binds this descriptor's field names, which the concept's
    /// identity does not cover.
    #[serde(skip)]
    implicit_plans: Memo<RwLock<HashMap<Adornment, Conjunction>>>,
    /// Every operand of the concept in sorted order, which numbers the
    /// bits of an [`Adornment`]. Asked for on every planned call.
    #[serde(skip)]
    sorted_operands: Memo<Arc<[String]>>,
}

impl ConceptDescriptor {
    /// Returns the description of this concept, if any.
    pub fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    /// Returns this descriptor with `description` set.
    ///
    /// The `From<[..]>` / `From<Vec<..>>` constructors only carry
    /// the attribute map and leave `description` as `None`; this
    /// is the builder-style way to attach one. An empty string is
    /// treated as absent (`description` stays `None`) so a concept
    /// with no doc comment doesn't serialize a blank field.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        let description = description.into();
        // The implicit rule concludes this descriptor, description and
        // all, so a copy with another description needs its own.
        self.implicit = Memo::default();
        self.description = if description.is_empty() {
            None
        } else {
            Some(description)
        };
        self
    }

    /// Returns a reference to this concept's attributes (required
    /// and optional alike). Use [`AttributeDescriptor::is_optional`]
    /// to tell them apart.
    pub fn with(&self) -> &NamedAttributes {
        &self.with
    }

    /// Validates the provided parameters against the schema of the attributes.
    pub fn conform(&self, parameters: Parameters) -> Result<Parameters, TypeError> {
        for (name, field) in self.with().iter() {
            field
                .descriptor()
                .conform(parameters.get(name))
                .map_err(|e| e.at(name.into()))?;
        }

        Ok(parameters)
    }

    /// Returns an iterator over the concept's *required* operand
    /// names, starting with `"this"` followed by the required
    /// attribute keys.
    ///
    /// Optional attributes are excluded: they may resolve to
    /// `Absent`, so they are not subject to the required-head
    /// grounding check. Use [`Self::with`] to enumerate every
    /// attribute including optional ones.
    pub fn required_operands(&self) -> impl Iterator<Item = String> + '_ {
        iter::once("this".to_string()).chain(
            self.with()
                .iter()
                .filter(|(_, attribute)| !attribute.is_optional())
                .flat_map(|(name, field)| Self::field_operands(name, field)),
        )
    }

    /// Every operand of this concept: `this`, each field, and the
    /// key operand of each keyed-collection field.
    pub fn operands(&self) -> impl Iterator<Item = String> + '_ {
        iter::once("this".to_string()).chain(
            self.with()
                .iter()
                .flat_map(|(name, field)| Self::field_operands(name, field)),
        )
    }

    /// The operands one field contributes: its own name, plus the
    /// key operand when it is a keyed collection. A collection
    /// entry is a `(key, value)` pair, and both halves are bound by
    /// the concept's own rule, so both are operands a query may
    /// bind and a conclusion carries.
    fn field_operands(name: &str, field: &ConceptFieldDescriptor) -> Vec<String> {
        match field.the() {
            The::Relation(_) => vec![name.to_string()],
            The::Collection { .. } => {
                vec![name.to_string(), The::key_operand(name)]
            }
        }
    }

    /// Every [operand](Self::operands) in sorted order: the numbering an
    /// [`Adornment`] of a call of this concept is taken over.
    pub fn sorted_operands(&self) -> Arc<[String]> {
        self.sorted_operands
            .get_or_init(|| {
                let mut operands: Vec<String> = self.operands().collect();
                operands.sort();
                operands.into()
            })
            .clone()
    }

    /// The operand name an [attribute concept](Self::of_attribute)
    /// binds its value under: the attribute triple's own `is` slot.
    pub const VALUE: &'static str = "is";

    /// The attribute concept over `field`: the concept whose only
    /// attribute is the field's, named [`VALUE`](Self::VALUE).
    ///
    /// This is the relation a rule derives into and a concept selects
    /// from. Its identity is the attribute's alone, so a user-declared
    /// single-attribute concept over the same attribute is the same
    /// node. Optionality and conformance are properties of a field's
    /// place in a concept, not of the relation, so neither carries
    /// over.
    pub fn of_attribute(field: &ConceptFieldDescriptor) -> Self {
        field.attribute_concept().clone()
    }

    /// [`of_attribute`](Self::of_attribute) computed afresh: what the
    /// field memoises.
    pub(crate) fn attribute_concept(field: &ConceptFieldDescriptor) -> Self {
        descriptor_from_with(
            NamedAttributes::try_from(vec![(
                Self::VALUE.to_string(),
                ConceptFieldDescriptor::required(field.descriptor().clone()),
            )])
            .expect("a single required attribute is a well-formed concept"),
        )
    }

    /// Whether an application of this concept may bind `name`: its
    /// entity, one of its fields, a field's key, or a layer a field
    /// reads (`in: ?at`, bound under `at`).
    pub(crate) fn binds(&self, name: &str) -> bool {
        name == "this"
            || self.with().iter().any(|(field, descriptor)| {
                field == name
                    || (matches!(descriptor.the(), The::Collection { .. })
                        && The::is_key_operand(name, field))
                    || descriptor.descriptor().layer().and_then(Term::name) == Some(name)
            })
    }

    /// The field of this concept when it is an attribute concept: a
    /// single required, non-conforming attribute. Such a concept is
    /// the relation of that attribute, whatever the field is named.
    pub fn attribute_field(&self) -> Option<(&str, &ConceptFieldDescriptor)> {
        let mut fields = self.with().iter();
        let (name, field) = fields.next()?;
        if fields.next().is_some()
            || field.is_optional()
            || field.conforms().is_some()
            || field.pick().is_some()
        {
            return None;
        }
        Some((name, field))
    }

    /// The relation this concept picks one claim of per entity, when it
    /// is a concept of one required field that picks: the attribute
    /// concept of that field, which reads every claim. What such a
    /// concept answers for an entity moves exactly when that relation's
    /// claims for the entity do.
    pub fn picked_relation(&self) -> Option<&ConceptDescriptor> {
        let mut fields = self.with().iter();
        let (_, field) = fields.next()?;
        if fields.next().is_some() || field.is_optional() || field.conforms().is_some() {
            return None;
        }
        field.pick()?;
        Some(field.attribute_concept())
    }

    /// Whether some field reads a layer the terms of an application give.
    pub fn takes_a_layer(&self) -> bool {
        self.with().iter().any(|(_, field)| {
            let layer = field.descriptor().layer();
            layer.is_some_and(|layer| !matches!(layer, Term::Constant(_)))
        })
    }

    /// The keyed-collection fields of this concept.
    pub fn collections(&self) -> impl Iterator<Item = (&str, &ConceptFieldDescriptor)> {
        self.with()
            .iter()
            .filter(|(_, field)| field.the().attribute().is_none())
    }

    /// Derives a `Schema` from this descriptor's attributes.
    pub fn schema(&self) -> Schema {
        Schema::from(self)
    }

    /// The concept's identity: its merkle reference under
    /// [`CONCEPT`](crate::identity::CONCEPT).
    ///
    /// It maps each attribute, by the attribute's
    /// [reference](AttributeDescriptor::reference), to the field's options:
    /// `optional` to `true` for an optional field, and `conforms` to the
    /// reference of the concept a concept-typed field's value conforms to,
    /// and `pick` to the pick's name for a field that declares one.
    /// A required plain field's options are the empty map. Field names and
    /// the description are not part of it, and the attributes and the target
    /// concept enter by reference, so the concept is the same whether they
    /// are embedded or linked.
    pub fn reference(&self) -> Reference {
        self.identity.get_or_init(|| self.identify()).0
    }

    fn identify(&self) -> (Reference, Entity) {
        let entries = self.with().iter().map(|(_name, field)| {
            let mut options = Vec::new();
            if field.is_optional() {
                options.push((field::OPTIONAL, field::TRUE));
            }
            if let Some(target) = field.conforms() {
                options.push((field::CONFORMS, target.reference()));
            }
            if let Some(aggregate) = field.pick() {
                options.push((
                    field::PICK,
                    SYMBOL.reference_of(aggregate.name().as_bytes()),
                ));
            }
            (
                field.descriptor().reference(),
                ReferenceType::MAP.map(options),
            )
        });
        let reference = CONCEPT.map(entries);
        (reference, identity::entity("concept:", reference))
    }

    /// This concept with no descriptions, its own or its attributes':
    /// what identity sees.
    pub(crate) fn without_descriptions(&self) -> Self {
        let fields: Vec<(String, ConceptFieldDescriptor)> = self
            .with()
            .iter()
            .map(|(name, field)| (name.to_string(), field.without_descriptions()))
            .collect();
        Self::try_from(fields).unwrap_or_else(|_| self.clone())
    }

    /// The concept's entity: `concept:` followed by its
    /// [reference](Self::reference) in base58. It identifies the concept as a
    /// type, not any of its instances.
    pub fn this(&self) -> Entity {
        self.identity.get_or_init(|| self.identify()).1.clone()
    }

    /// The cell this concept's identity is kept in, shared with every
    /// copy of it and filled the first time any asks for
    /// [`this`](Self::this): what a read holds to name its concept
    /// without computing the identity itself.
    pub(crate) fn identity_cell(&self) -> Memo<(Reference, Entity)> {
        self.identity.clone()
    }

    /// The concept's implicit rule: an entity carrying every required
    /// attribute is an instance.
    pub fn implicit_rule(&self) -> DeductiveRule {
        self.implicit
            .get_or_init(|| {
                // The rule concludes a copy of this descriptor. The copy
                // must not share the memo the rule is about to be kept
                // in, or the rule would hold the cell that holds it and
                // neither would ever be freed.
                let mut conclusion = self.clone();
                conclusion.implicit = Memo::default();
                Arc::new(DeductiveRule::from(&conclusion))
            })
            .as_ref()
            .clone()
    }

    /// A weak handle on the implicit rule, to check it is freed with the
    /// descriptor.
    #[cfg(test)]
    fn implicit_weak(&self) -> Weak<DeductiveRule> {
        Arc::downgrade(
            self.implicit
                .get_or_init(|| unreachable!("the implicit rule is computed first")),
        )
    }

    /// The implicit rule's plan under `adornment`, computed with `plan`
    /// on the first ask and reused by every clone of this descriptor.
    pub(crate) fn implicit_plan(
        &self,
        adornment: Adornment,
        plan: impl FnOnce() -> Conjunction,
    ) -> Conjunction {
        let plans = self.implicit_plans.get_or_init(Default::default);
        if let Some(hit) = plans.read().unwrap().get(&adornment) {
            return hit.clone();
        }
        let planned = plan();
        plans.write().unwrap().insert(adornment, planned.clone());
        planned
    }

    /// Creates a query application for this concept descriptor.
    pub fn apply(&self, parameters: Parameters) -> Result<Proposition, TypeError> {
        Ok(Proposition::Concept(ConceptQuery {
            terms: self.conform(parameters)?,
            predicate: self.clone(),
        }))
    }

    /// Validates a model against this descriptor's schema and creates an instance.
    fn conform_model(&self, model: Model) -> Result<ConceptStatement, TypeError> {
        let mut relations = vec![];
        for (name, field) in self.with().iter() {
            if let Some(value) = model.attributes.get(name) {
                let mut relation = field
                    .descriptor()
                    .resolve(value.clone())
                    .map_err(|e| e.at(name.to_string()))?;
                // A field whose descriptor reads a variable layer (`in:
                // ?where`) lands where the instance binds that variable.
                if let Some(layer) = field.descriptor().layer().and_then(Term::name) {
                    match model.attributes.get(layer) {
                        Some(Value::Entity(layer)) => relation.layer = Some(layer.clone()),
                        Some(other) => {
                            return Err(TypeError::TypeMismatch {
                                binding: layer.to_string(),
                                expected: Type::Entity,
                                actual: Box::new(Term::Constant(other.clone())),
                            });
                        }
                        None => {}
                    }
                }
                relations.push(relation);
            } else if !field.is_optional() {
                return Err(TypeError::OmittedRequirement {
                    binding: name.into(),
                });
            }
        }
        Ok(ConceptStatement {
            this: model.this,
            with: relations,
        })
    }

    /// Creates a builder for editing an existing entity with this descriptor's schema.
    pub fn edit(&self, entity: Entity) -> Builder<'_> {
        Builder::edit(entity, self)
    }

    /// Creates a builder for creating a new entity with this descriptor's schema.
    pub fn create(&self) -> Builder<'_> {
        Builder::new(self)
    }
}

/// Build a [`ConceptDescriptor`] from a validated [`NamedAttributes`]
/// set. Private: the only way to obtain a `NamedAttributes` is
/// through its own (fallible) constructors, which guarantee at least
/// one required attribute, so reaching here means the invariant
/// already holds.
fn descriptor_from_with(with: NamedAttributes) -> ConceptDescriptor {
    ConceptDescriptor {
        description: None,
        with,
        identity: Memo::default(),
        implicit: Memo::default(),
        implicit_plans: Memo::default(),
        sorted_operands: Memo::default(),
    }
}

/// Wrap a `(name, AttributeDescriptor)` pair as a *required* concept
/// field. The collection `TryFrom` impls accept bare attribute
/// descriptors for ergonomics: a hand-written
/// `ConceptDescriptor::try_from([("name", AttributeDescriptor::new(..))])`
/// means "this attribute is required." Optional fields are built via
/// [`ConceptFieldDescriptor::optional`] and the
/// `ConceptFieldDescriptor`-keyed `TryFrom` impls.
fn required_field<K: Into<String>>(
    (name, attr): (K, AttributeDescriptor),
) -> (String, ConceptFieldDescriptor) {
    (name.into(), ConceptFieldDescriptor::required(attr))
}

impl<const N: usize> TryFrom<[(&str, AttributeDescriptor); N]> for ConceptDescriptor {
    type Error = TypeError;

    fn try_from(arr: [(&str, AttributeDescriptor); N]) -> Result<Self, Self::Error> {
        let pairs: Vec<_> = arr.into_iter().map(required_field).collect();
        Ok(descriptor_from_with(NamedAttributes::try_from(pairs)?))
    }
}

impl<const N: usize> TryFrom<[(String, AttributeDescriptor); N]> for ConceptDescriptor {
    type Error = TypeError;

    fn try_from(arr: [(String, AttributeDescriptor); N]) -> Result<Self, Self::Error> {
        let pairs: Vec<_> = arr.into_iter().map(required_field).collect();
        Ok(descriptor_from_with(NamedAttributes::try_from(pairs)?))
    }
}

impl TryFrom<Vec<(&str, AttributeDescriptor)>> for ConceptDescriptor {
    type Error = TypeError;

    fn try_from(vec: Vec<(&str, AttributeDescriptor)>) -> Result<Self, Self::Error> {
        let pairs: Vec<_> = vec.into_iter().map(required_field).collect();
        Ok(descriptor_from_with(NamedAttributes::try_from(pairs)?))
    }
}

impl TryFrom<Vec<(String, AttributeDescriptor)>> for ConceptDescriptor {
    type Error = TypeError;

    fn try_from(vec: Vec<(String, AttributeDescriptor)>) -> Result<Self, Self::Error> {
        let pairs: Vec<_> = vec.into_iter().map(required_field).collect();
        Ok(descriptor_from_with(NamedAttributes::try_from(pairs)?))
    }
}

impl TryFrom<HashMap<String, AttributeDescriptor>> for ConceptDescriptor {
    type Error = TypeError;

    fn try_from(map: HashMap<String, AttributeDescriptor>) -> Result<Self, Self::Error> {
        let pairs: Vec<_> = map.into_iter().map(required_field).collect();
        Ok(descriptor_from_with(NamedAttributes::try_from(pairs)?))
    }
}

/// Build a descriptor directly from already-wrapped concept fields
/// (required and/or optional). Used by the `#[derive(Concept)]`
/// macro path, which tags each field's optionality before building.
impl TryFrom<Vec<(String, ConceptFieldDescriptor)>> for ConceptDescriptor {
    type Error = TypeError;

    fn try_from(fields: Vec<(String, ConceptFieldDescriptor)>) -> Result<Self, Self::Error> {
        Ok(descriptor_from_with(NamedAttributes::try_from(fields)?))
    }
}

impl From<&ConceptDescriptor> for Schema {
    fn from(predicate: &ConceptDescriptor) -> Self {
        let mut schema = Schema::new();
        for (name, field) in predicate.with().iter() {
            // A `maybe` field is set-widened: the concept yields the
            // slot bound to `Absent` when the entity lacks the fact,
            // so the slot's content type must admit `Nothing`: the
            // consuming rule's TypeEnv has to know an Absent binding
            // can arrive through this boundary. An untyped optional
            // field widens the full value set.
            let content_type = match (field.content_type(), field.is_optional()) {
                (Some(ty), false) => Some(Kind::from(ty)),
                (Some(ty), true) => Some(Kind::from(ty).optional()),
                (None, true) => Some(Kind::from(Primitive::ALL).optional()),
                (None, false) => None,
            };
            // A concept-typed field's slot carries the conformance
            // refinement, so a consuming rule's TypeEnv sees which
            // concept the entity must satisfy. The field is
            // entity-valued by construction, so the meet is never
            // empty.
            let content_type = match (content_type, field.conforms()) {
                (Some(kind), Some(target)) => Some(
                    kind.with_conformance(ConceptRef(target.this().to_string()))
                        .expect("a conforming field is entity-valued by construction"),
                ),
                (kind, _) => kind,
            };
            schema.insert(
                name.into(),
                Field {
                    description: field.description().into(),
                    content_type,
                    // Every concept slot is `Optional` at the schema
                    // layer: a `concept:` query *produces* its fields
                    // rather than requiring the caller to supply them.
                    // Derivability is orthogonal to set-widening,
                    // which lives in the content type above.
                    requirement: Requirement::Optional,
                    cardinality: field.cardinality(),
                },
            );
            // A variable layer (`in: ?where`) is a slot of the concept
            // too: bound, it narrows the field's read to one layer;
            // unbound, the read binds it to where each row came from.
            if let Some(layer) = field.descriptor().layer().and_then(Term::name)
                && !schema.contains(layer)
            {
                schema.insert(
                    layer.into(),
                    Field {
                        description: format!("The layer `{name}` is read from"),
                        content_type: Some(Kind::from(Type::Entity)),
                        requirement: Requirement::Optional,
                        cardinality: Cardinality::One,
                    },
                );
            }
        }

        // A collection field's key rides as its own operand: the
        // name half of the matched attribute, bound by the concept's
        // rule through `dialog/attribute-parts`. Text, because a
        // position and a symbol are both spelled as text once split
        // from the domain.
        for (name, field) in predicate.collections() {
            schema.insert(
                The::key_operand(name),
                Field {
                    description: format!("The key of an entry of {name}"),
                    content_type: Some(Kind::from(Type::String)),
                    requirement: Requirement::Optional,
                    cardinality: field.cardinality(),
                },
            );
        }

        if !schema.contains("this") {
            schema.insert(
                "this".into(),
                Field {
                    description: "The entity that this model represents".into(),
                    content_type: Some(Kind::from(Type::Entity)),
                    requirement: Requirement::Optional,
                    cardinality: Cardinality::One,
                },
            );
        }

        schema
    }
}

/// A model representing the data for a concept instance before validation.
#[derive(Debug, Clone)]
struct Model {
    /// The entity that this model represents
    pub this: Entity,
    /// Raw attribute values keyed by attribute name
    pub attributes: HashMap<String, Value>,
}

/// A validated instance of a concept.
///
/// This represents a concept instance that has been validated against its schema,
/// with all attributes properly typed and confirmed to exist. Can be converted
/// to facts for storage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConceptStatement {
    /// The entity this instance represents
    pub this: Entity,
    /// The validated relations (attribute-value pairs) for this instance
    pub with: Vec<Attribution>,
}
impl ConceptStatement {
    /// Returns a reference to the entity this instance represents.
    pub fn this(&self) -> &'_ Entity {
        &self.this
    }

    /// Returns a reference to the validated relations for this instance.
    pub fn attributes(&self) -> &'_ Vec<Attribution> {
        &self.with
    }
}

impl Statement for ConceptStatement {
    fn assert(self, update: &mut impl Update) {
        // Each field is written under its own cardinality, as an
        // attribute statement is: a cardinality one field's write
        // succeeds the newest claim its cell holds, and is a no-op when
        // the cell already reads as the written value.
        for attribution in self.with {
            match attribution.layer {
                Some(layer) => update.associate_through_in(
                    layer,
                    attribution.the,
                    self.this.clone(),
                    attribution.is,
                    attribution.cardinality,
                    attribution.lens,
                ),
                None => update.associate_through(
                    attribution.the,
                    self.this.clone(),
                    attribution.is,
                    attribution.cardinality,
                    attribution.lens,
                ),
            }
        }
    }
    fn retract(self, update: &mut impl Update) {
        for attribution in self.with {
            match attribution.layer {
                Some(layer) => update.dissociate_through_in(
                    layer,
                    attribution.the,
                    self.this.clone(),
                    attribution.is,
                    attribution.cardinality,
                    attribution.lens,
                ),
                None => update.dissociate_through(
                    attribution.the,
                    self.this.clone(),
                    attribution.is,
                    attribution.cardinality,
                    attribution.lens,
                ),
            }
        }
    }
}

impl Not for ConceptStatement {
    type Output = Retraction<Self>;

    fn not(self) -> Self::Output {
        Retraction(self)
    }
}

/// A builder for constructing concept instances with validation.
#[derive(Debug, Clone)]
pub struct Builder<'a> {
    predicate: &'a ConceptDescriptor,
    model: Model,
}
impl<'a> Builder<'a> {
    /// Creates a new builder for a fresh entity.
    pub fn new(predicate: &'a ConceptDescriptor) -> Self {
        Self::edit(
            Entity::new().expect("should be able to generate new entity"),
            predicate,
        )
    }

    /// Creates a new builder for editing an existing entity.
    pub fn edit(this: Entity, predicate: &'a ConceptDescriptor) -> Self {
        Builder {
            predicate,
            model: Model {
                this,
                attributes: HashMap::new(),
            },
        }
    }

    /// Sets an attribute value for the concept instance being built.
    pub fn with<T: Scalar>(mut self, name: &str, value: T) -> Self {
        self.model.attributes.insert(name.into(), value.into());
        self
    }

    /// Builds and validates the concept instance.
    pub fn build(self) -> Result<ConceptStatement, TypeError> {
        self.predicate.conform_model(self.model)
    }
}

/// A dynamic conclusion: an entity with its resolved field values.
///
/// Field values are accessed by the term bindings from the query.
/// The `terms` map provides the mapping from field names to variable terms
/// used in the match.
#[derive(Debug, Clone)]
pub struct ConceptConclusion {
    this: This,
    terms: Parameters,
    source: Match,
}

/// A conclusion's entity: held, or the scanned row that holds it in place,
/// whose cache builds the entity the first time it is asked for. A caller
/// that hands rows on never builds it, and one that compares entities
/// compares the stored URIs.
#[derive(Debug, Clone)]
enum This {
    Held(Entity),
    Scanned(Arc<Scanned>),
}

/// A conclusion is a row: its identity is the entity plus the value
/// each operand resolved to. Whether an operand was supplied as a
/// constant or bound through a variable is how the row was *asked
/// for*, not what it *is* — a subscription re-deriving one entity
/// pins `this` to a constant, and the rows it yields must still
/// compare equal to the ones retained from the open query, or every
/// maintenance emits a retract-and-reassert of unchanged rows.
///
/// An operand that holds a pattern is a row's by the variables inside
/// it: the variable standing for the whole value is not the one a run
/// binds when the pattern holds a blank, so two rows that took apart
/// different values would otherwise compare equal.
impl PartialEq for ConceptConclusion {
    fn eq(&self, other: &Self) -> bool {
        self.entity() == other.entity()
            && self.values() == other.values()
            && (!self.terms.has_shapes() || self.leaves() == other.leaves())
    }
}

impl ConceptConclusion {
    /// What `term` resolves to in this row, `None` when absent or unbound.
    fn resolve(&self, term: &Term<Any>) -> Option<Value> {
        match term {
            Term::Constant(value) => Some(value.clone()),
            Term::Variable {
                name: Some(name), ..
            } => match self.source.lookup(&Term::<Any>::var(name.clone())) {
                Ok(Binding::Present(value)) => Some(value),
                _ => None,
            },
            Term::Variable { name: None, .. } => None,
        }
    }

    /// Each operand's resolved value, `None` when absent or unbound.
    fn values(&self) -> BTreeMap<&str, Option<Value>> {
        self.terms
            .iter()
            .map(|(operand, term)| (operand.as_str(), self.resolve(term)))
            .collect()
    }

    /// The value of each variable inside the patterns the operands hold.
    fn leaves(&self) -> BTreeMap<&str, Option<Value>> {
        self.terms
            .shapes()
            .flat_map(|(_, pattern)| pattern.terms())
            .filter_map(|term| Some((term.name()?, self.resolve(term))))
            .collect()
    }
}

impl ConceptConclusion {
    /// Returns the entity this conclusion describes.
    pub fn entity(&self) -> &Entity {
        match &self.this {
            This::Held(entity) => entity,
            This::Scanned(row) => match row.binding(Part::Of) {
                Binding::Present(Value::Entity(entity)) => entity,
                _ => unreachable!("a scanned row's entity is an entity"),
            },
        }
    }

    /// The URI of the entity this conclusion describes, as the row holds
    /// it: no entity is built to answer.
    pub fn this_uri(&self) -> &str {
        match &self.this {
            This::Held(entity) => entity.as_str(),
            This::Scanned(row) => row.of_str(),
        }
    }

    /// A field's value read in place: `None` when the field is not one
    /// of the query's terms or its variable is unbound, `Some(None)` when
    /// it is absent. Reads nothing into an owned [`Value`]: the reading
    /// counterpart of [`Self::get`] for a caller that hands values on.
    pub fn view(&self, field: &str) -> Option<Option<dialog_corpus::ValueView<'_>>> {
        match self.terms.get(field)? {
            Term::Constant(value) => Some(Some(dialog_corpus::ValueView::from(value))),
            Term::Variable {
                name: Some(name), ..
            } => self.source.view(name),
            Term::Variable { name: None, .. } => None,
        }
    }

    /// The query's terms, by field.
    pub fn terms(&self) -> &Parameters {
        &self.terms
    }

    /// Look up a field value by its concept field name (e.g. "name", "age").
    pub fn get<T>(&self, field: &str) -> Result<T, EvaluationError>
    where
        T: Scalar + TryFrom<Value>,
    {
        let param = self
            .terms
            .get(field)
            .ok_or_else(|| EvaluationError::UnboundVariable {
                variable_name: field.to_string(),
            })?;
        match param {
            Term::Variable {
                name: Some(name), ..
            } => {
                let typed_term: Term<T> = Term::var(name.clone());
                T::try_from(self.source.lookup(&Term::from(&typed_term))?.content()?).map_err(
                    |_| EvaluationError::UnboundVariable {
                        variable_name: field.to_string(),
                    },
                )
            }
            Term::Constant(value) => {
                T::try_from(value.clone()).map_err(|_| EvaluationError::UnboundVariable {
                    variable_name: field.to_string(),
                })
            }
            Term::Variable { name: None, .. } => Err(EvaluationError::UnboundVariable {
                variable_name: field.to_string(),
            }),
        }
    }

    /// Returns a reference to the raw match.
    pub fn source(&self) -> &Match {
        &self.source
    }
}

impl Conclusion for ConceptConclusion {
    fn this(&self) -> &Entity {
        self.entity()
    }

    fn this_uri(&self) -> &str {
        ConceptConclusion::this_uri(self)
    }

    /// The entity and each operand's value, hashed. Two conclusions are
    /// equal when their entities and their operands' values are (and,
    /// where an operand holds a pattern, the values of the variables in
    /// it, which only tell more rows apart), and a [`Value`] hashes as it
    /// compares: a float by its bits, as it is told equal.
    fn fingerprint(&self) -> Option<u64> {
        let mut hasher = DefaultHasher::new();
        self.this_uri().hash(&mut hasher);
        for (operand, term) in self.terms.iter() {
            operand.hash(&mut hasher);
            self.resolve(term).hash(&mut hasher);
        }
        Some(hasher.finish())
    }
}

impl From<ConceptDescriptor> for Entity {
    fn from(predicate: ConceptDescriptor) -> Self {
        predicate.this()
    }
}

impl From<ConceptQuery> for ConceptDescriptor {
    fn from(app: ConceptQuery) -> Self {
        app.predicate
    }
}

impl Application for ConceptQuery {
    type Conclusion = ConceptConclusion;

    /// Evaluates the application, each constant conformed to the type its
    /// field declares. A bound a term states in its type is asked of each row,
    /// as a rule's body asks it ([`stated`](crate::stated)).
    fn evaluate<'a, Env, M: Selection + 'a>(self, selection: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        let (query, bounds) = match stated::asked(&self.terms) {
            Some((terms, bounds)) => {
                let predicate = self.predicate;
                (ConceptQuery { predicate, terms }, bounds)
            }
            None => (self, Vec::new()),
        };
        query
            .evaluate_application(selection, env)
            .try_filter_map(move |row| {
                let holds = bounds.iter().try_fold(true, |held, bound| {
                    Ok::<_, EvaluationError>(held && bound.holds(&row)?)
                });
                future::ready(holds.map(|held| held.then_some(row)))
            })
    }

    fn restrict(&self, entity: &Entity) -> Restriction<Self> {
        match self.terms.get("this") {
            Some(Term::Constant(Value::Entity(this))) if this == entity => {
                Restriction::Scoped(self.clone())
            }
            Some(Term::Constant(_)) => Restriction::Unaffected,
            Some(Term::Variable {
                name: Some(name), ..
            }) if self
                .terms
                .iter()
                .any(|(param, term)| param != "this" && term.name() == Some(name)) =>
            {
                // `this` joins another field through a shared
                // variable name; pinning it to a constant would
                // sever the join.
                Restriction::Unsupported
            }
            _ => {
                let mut terms = self.terms.clone();
                terms.insert(
                    "this".to_string(),
                    Term::Constant(Value::Entity(entity.clone())),
                );
                Restriction::Scoped(ConceptQuery {
                    terms,
                    predicate: self.predicate.clone(),
                })
            }
        }
    }

    fn concept(&self) -> Option<&ConceptDescriptor> {
        Some(&self.predicate)
    }

    fn terms(&self) -> Option<&Parameters> {
        Some(&self.terms)
    }

    /// A concept conclusion keeps the match it was realized from, and
    /// [`adopt`](Application::adopt) puts back the subject a
    /// restriction pinned, so a maintained row gives the bindings a
    /// recomputed one does.
    fn bindings(&self, conclusion: &ConceptConclusion) -> Option<Match> {
        Some(conclusion.source.clone())
    }

    fn binds(&self) -> Option<Vec<&str>> {
        let mut names = Vec::new();
        for name in self.terms.leaves().filter_map(Term::name) {
            if !names.contains(&name) {
                names.push(name);
            }
        }
        Some(names)
    }

    /// A restriction pins `this` to a constant, so the rows it realizes
    /// carry the restricted terms and a match with no binding for this
    /// query's `this` variable. Put both back: the row then reads, term
    /// by term and binding by binding, like the one this query realizes
    /// for the same facts.
    fn adopt(&self, conclusion: ConceptConclusion) -> Result<ConceptConclusion, EvaluationError> {
        let this = conclusion.entity().clone();
        let ConceptConclusion { mut source, .. } = conclusion;
        if let Some(term @ Term::Variable { name: Some(_), .. }) = self.terms.get("this") {
            source.bind(term, Value::Entity(this.clone()))?;
        }
        Ok(ConceptConclusion {
            this: This::Held(this),
            terms: self.terms.clone(),
            source,
        })
    }

    fn realize(&self, source: Match) -> Result<Self::Conclusion, EvaluationError> {
        let this_param =
            self.terms
                .get("this")
                .ok_or_else(|| EvaluationError::UnboundVariable {
                    variable_name: "this".to_string(),
                })?;
        let this: This = match this_param {
            Term::Variable {
                name: Some(name), ..
            } => match source.scanned(name) {
                // In place: the scanned row's entity, built when asked for.
                Some((row, Part::Of)) => This::Scanned(Arc::clone(row)),
                _ => {
                    let typed_term: Term<Entity> = Term::var(name.clone());
                    This::Held(Entity::try_from(
                        source.lookup(&Term::from(&typed_term))?.content()?,
                    )?)
                }
            },
            Term::Constant(value) => match value {
                Value::Entity(e) => This::Held(e.clone()),
                _ => {
                    return Err(EvaluationError::UnboundVariable {
                        variable_name: "this".to_string(),
                    });
                }
            },
            Term::Variable { name: None, .. } => {
                return Err(EvaluationError::UnboundVariable {
                    variable_name: "this".to_string(),
                });
            }
        };
        Ok(ConceptConclusion {
            this,
            terms: self.terms.clone(),
            source,
        })
    }
}

impl Predicate for ConceptDescriptor {
    type Conclusion = ConceptConclusion;
    type Application = ConceptQuery;
    type Descriptor = ConceptDescriptor;
}

impl Concept for ConceptDescriptor {
    type Term = ();

    fn this(&self) -> Entity {
        ConceptDescriptor::this(self)
    }
}

#[cfg(test)]
mod tests {
    extern crate self as dialog_query;

    use super::*;
    use crate::corpus::Type;
    use crate::the;
    use crate::{Attribute, Concept};
    use std::error::Error;

    /// The implicit rule concludes a copy of its descriptor. Clones share
    /// the memo the rule is kept in, so a rule holding a plain copy holds
    /// the cell that holds the rule, and neither is ever freed. Every
    /// descriptor a query builds and assembles rules for would leak.
    #[dialog_common::test]
    fn it_frees_a_descriptor_whose_implicit_rule_was_computed() {
        let descriptor = ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("user/name"),
                "User's name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let rule = descriptor.implicit_rule();
        let weak = descriptor.implicit_weak();
        drop(rule);
        drop(descriptor);

        assert!(
            weak.upgrade().is_none(),
            "the implicit rule keeps its descriptor alive, and the descriptor the rule"
        );
    }

    #[dialog_common::test]
    fn it_serializes_to_expected_json() {
        let predicate = ConceptDescriptor::try_from([
            (
                "name",
                AttributeDescriptor::new(
                    the!("user/name"),
                    "User's name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("user/age"),
                    "User's age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let json = serde_json::to_string(&predicate).expect("Should serialize");

        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");
        let obj = parsed.as_object().expect("Should be object");

        let with_obj = obj["with"].as_object().expect("Should have 'with' wrapper");
        assert_eq!(with_obj.len(), 2);

        let name_attr = with_obj["name"]
            .as_object()
            .expect("Should have name attribute");
        assert_eq!(name_attr["the"], "user/name");
        assert_eq!(name_attr["description"], "User's name");
        assert!(name_attr.get("cardinality").is_none());
        assert_eq!(name_attr["as"], "text:");

        let age_attr = with_obj["age"]
            .as_object()
            .expect("Should have age attribute");
        assert_eq!(age_attr["the"], "user/age");
        assert_eq!(age_attr["description"], "User's age");
        assert!(age_attr.get("cardinality").is_none());
        assert_eq!(age_attr["as"], "natural:");
    }

    #[dialog_common::test]
    fn it_deserializes_from_json() {
        let json = r#"{
            "with": {
                "email": {
                    "the": "person/email",
                    "description": "Person's email address",
                    "as": "text:"
                },
                "active": {
                    "the": "person/active",
                    "description": "Whether person is active",
                    "as": "boolean:"
                }
            }
        }"#;

        let predicate: ConceptDescriptor = serde_json::from_str(json).expect("Should deserialize");

        assert!(
            predicate.this().to_string().starts_with("concept:"),
            "Operator should be a concept URI"
        );
        assert_eq!(predicate.with().iter().count(), 2);

        let email_attr = predicate
            .with()
            .iter()
            .find(|(k, _)| *k == "email")
            .map(|(_, v)| v)
            .expect("Should have email attribute");
        assert_eq!(email_attr.domain(), "person");
        assert_eq!(email_attr.name(), Some("email"));
        assert_eq!(email_attr.description(), "Person's email address");
        assert_eq!(email_attr.content_type(), Some(Type::String));

        let active_attr = predicate
            .with()
            .iter()
            .find(|(k, _)| *k == "active")
            .map(|(_, v)| v)
            .expect("Should have active attribute");
        assert_eq!(active_attr.domain(), "person");
        assert_eq!(active_attr.name(), Some("active"));
        assert_eq!(active_attr.description(), "Whether person is active");
        assert_eq!(active_attr.content_type(), Some(Type::Boolean));
    }

    #[dialog_common::test]
    fn it_deserializes_with_description() {
        let json = r#"{
            "description": "A user profile",
            "with": {
                "name": {
                    "the": "user/name",
                    "description": "User's name",
                    "as": "text:"
                }
            }
        }"#;

        let predicate: ConceptDescriptor = serde_json::from_str(json).expect("Should deserialize");
        assert_eq!(predicate.description(), Some("A user profile"));
        assert_eq!(predicate.with().iter().count(), 1);
    }

    #[dialog_common::test]
    fn it_serializes_with_description() {
        let mut predicate = ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("user/name"),
                "User's name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        predicate.description = Some("A user profile".to_string());

        let json = serde_json::to_string(&predicate).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");

        assert_eq!(parsed["description"], "A user profile");
        assert!(parsed["with"].is_object());
    }

    #[dialog_common::test]
    fn it_omits_null_description_in_json() {
        let predicate = ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("user/name"),
                "User's name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let json = serde_json::to_string(&predicate).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");

        assert!(parsed.get("description").is_none());
        assert!(parsed["with"].is_object());
    }

    #[dialog_common::test]
    fn it_round_trips_through_json() {
        let original = ConceptDescriptor::try_from([(
            "score",
            AttributeDescriptor::new(
                the!("game/score"),
                "Game score",
                Cardinality::One,
                Some(Type::UnsignedInt),
            ),
        )])
        .unwrap();

        let json = serde_json::to_string(&original).expect("Should serialize");
        let deserialized: ConceptDescriptor =
            serde_json::from_str(&json).expect("Should deserialize");

        assert_eq!(original.this(), deserialized.this());
        assert_eq!(
            original.with().iter().count(),
            deserialized.with().iter().count()
        );

        let orig_score = original
            .with()
            .iter()
            .find(|(k, _)| *k == "score")
            .map(|(_, v)| v)
            .unwrap();
        let deser_score = deserialized
            .with()
            .iter()
            .find(|(k, _)| *k == "score")
            .map(|(_, v)| v)
            .unwrap();
        assert_eq!(orig_score.domain(), deser_score.domain());
        assert_eq!(orig_score.name(), deser_score.name());
        assert_eq!(orig_score.description(), deser_score.description());
        assert_eq!(orig_score.content_type(), deser_score.content_type());
    }

    #[dialog_common::test]
    fn it_produces_expected_json_structure() {
        let predicate = ConceptDescriptor::try_from(vec![(
            "id".to_string(),
            AttributeDescriptor::new(
                the!("product/id"),
                "Product ID",
                Cardinality::One,
                Some(Type::UnsignedInt),
            ),
        )])
        .unwrap();

        let json = serde_json::to_string_pretty(&predicate).expect("Should serialize");

        let expected_structure = r#"{
  "with": {
    "id": {
      "the": "product/id",
      "description": "Product ID",
      "as": "natural:"
    }
  }
}"#;

        let actual: serde_json::Value = serde_json::from_str(&json).expect("Should parse actual");
        let expected: serde_json::Value =
            serde_json::from_str(expected_structure).expect("Should parse expected");

        assert_eq!(
            actual, expected,
            "JSON structure should match expected format"
        );
    }

    #[dialog_common::test]
    fn it_ignores_field_names_in_hash() {
        let pred1 = ConceptDescriptor::try_from(vec![
            (
                "field_a".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person's name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "field_b".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person's age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let pred2 = ConceptDescriptor::try_from(vec![
            (
                "different_field_1".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Person's name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "different_field_2".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Person's age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        assert_eq!(
            pred1.reference(),
            pred2.reference(),
            "Concepts with same attributes but different field names should have same hash"
        );

        assert_eq!(
            pred1.this().to_string(),
            pred2.this().to_string(),
            "Concepts with same attributes but different field names should have same URI"
        );
    }

    #[dialog_common::test]
    fn it_ignores_attribute_order_in_hash() {
        let pred1 = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let pred2 = ConceptDescriptor::try_from(vec![
            (
                "age".to_string(),
                AttributeDescriptor::new(
                    the!("person/age"),
                    "Age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
            (
                "name".to_string(),
                AttributeDescriptor::new(
                    the!("person/name"),
                    "Name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
        ])
        .unwrap();

        assert_eq!(
            pred1.reference(),
            pred2.reference(),
            "Concepts with same attributes in different order should have same hash"
        );

        assert_eq!(
            pred1.this().to_string(),
            pred2.this().to_string(),
            "Concepts with same attributes in different order should have same URI"
        );
    }

    #[dialog_common::test]
    fn it_hashes_differently_for_different_attributes() {
        let pred1 = ConceptDescriptor::try_from(vec![(
            "name".to_string(),
            AttributeDescriptor::new(
                the!("person/name"),
                "Name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let pred2 = ConceptDescriptor::try_from(vec![(
            "email".to_string(),
            AttributeDescriptor::new(
                the!("person/email"),
                "Email",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        assert_ne!(
            pred1.reference(),
            pred2.reference(),
            "Concepts with different attributes should have different hashes"
        );

        assert_ne!(
            pred1.this().to_string(),
            pred2.this().to_string(),
            "Concepts with different attributes should have different URIs"
        );
    }

    /// Validates serialized output conforms to dialog-schema.json Concept definition:
    /// - Top-level object
    /// - "with" key is required, maps field names to Attribute objects
    /// - "description" key is optional string
    /// - Each Attribute has "the" (required), optional "description", "cardinality", "as", "optional"
    /// - No unexpected top-level keys (only "description", "with")
    #[dialog_common::test]
    fn it_conforms_to_json_schema() {
        let predicate = ConceptDescriptor::try_from([
            (
                "name",
                AttributeDescriptor::new(
                    the!("user/name"),
                    "User's name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "age",
                AttributeDescriptor::new(
                    the!("user/age"),
                    "User's age",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
        ])
        .unwrap();

        let json = serde_json::to_string(&predicate).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");
        let obj = parsed.as_object().expect("Top-level must be object");

        // Only allowed top-level keys per schema: "description", "with"
        for key in obj.keys() {
            assert!(
                ["description", "with"].contains(&key.as_str()),
                "Unexpected top-level key: {key}"
            );
        }

        // "with" is required per schema
        let with = obj
            .get("with")
            .expect("'with' is required by schema")
            .as_object()
            .expect("'with' must be an object (NamedRelations)");

        // "with" must have at least one entry (minProperties: 1)
        assert!(
            !with.is_empty(),
            "'with' must have at least one attribute (minProperties: 1)"
        );

        // Each attribute in "with" must conform to Attribute schema
        for (field_name, attr_value) in with {
            let attr = attr_value
                .as_object()
                .unwrap_or_else(|| panic!("Attribute '{field_name}' must be an object"));

            // "the" is required per Attribute schema
            let the = attr
                .get("the")
                .unwrap_or_else(|| panic!("Attribute '{field_name}' must have 'the'"));
            let the_str = the
                .as_str()
                .unwrap_or_else(|| panic!("'the' in '{field_name}' must be a string"));

            // "the" must match domain/name pattern
            assert!(
                the_str.contains('/'),
                "'the' in '{field_name}' must be in domain/name format, got: {the_str}"
            );

            // Only allowed attribute keys per schema
            for key in attr.keys() {
                assert!(
                    ["the", "description", "cardinality", "as", "optional"].contains(&key.as_str()),
                    "Unexpected key '{key}' in attribute '{field_name}'"
                );
            }

            // "cardinality" if present must be "one" or "many"
            if let Some(card) = attr.get("cardinality") {
                let card_str = card.as_str().expect("cardinality must be a string");
                assert!(
                    ["one", "many"].contains(&card_str),
                    "Invalid cardinality '{card_str}' in '{field_name}'"
                );
            }
        }
    }

    /// Validates that a schema-conformant Concept fixture (as an external user
    /// would write it) round-trips correctly through deserialization and
    /// re-serialization.
    #[dialog_common::test]
    fn it_round_trips_schema_conformant_fixture() {
        let fixture = r#"{
            "description": "A recipe ingredient with quantity and unit",
            "with": {
                "quantity": {
                    "the": "diy.cook/quantity",
                    "description": "How much of this ingredient",
                    "cardinality": "one",
                    "as": "natural:"
                },
                "name": {
                    "the": "diy.cook/ingredient-name",
                    "description": "Name of the ingredient",
                    "as": "text:"
                }
            }
        }"#;

        let concept: ConceptDescriptor =
            serde_json::from_str(fixture).expect("Schema-conformant fixture should deserialize");

        assert_eq!(
            concept.description(),
            Some("A recipe ingredient with quantity and unit")
        );
        assert_eq!(concept.with().iter().count(), 2);

        // Re-serialize and verify the structure is preserved
        let json = serde_json::to_string(&concept).expect("Should re-serialize");
        let reparsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");

        assert_eq!(
            reparsed["description"],
            "A recipe ingredient with quantity and unit"
        );

        let with = reparsed["with"].as_object().expect("Should have 'with'");
        assert_eq!(with["quantity"]["the"], "diy.cook/quantity");
        assert_eq!(with["name"]["the"], "diy.cook/ingredient-name");
        assert_eq!(with["name"]["as"], "text:");
    }

    /// Validates that a minimal schema-conformant fixture (only required fields)
    /// deserializes correctly.
    #[dialog_common::test]
    fn it_accepts_minimal_schema_fixture() {
        let fixture = r#"{
            "with": {
                "status": {
                    "the": "task/status"
                }
            }
        }"#;

        let concept: ConceptDescriptor =
            serde_json::from_str(fixture).expect("Minimal fixture should deserialize");

        assert_eq!(concept.description(), None);
        assert_eq!(concept.with().iter().count(), 1);

        let (name, attr) = concept.with().iter().next().unwrap();
        assert_eq!(name, "status");
        assert_eq!(attr.domain(), "task");
        assert_eq!(attr.name(), Some("status"));
    }

    #[dialog_common::test]
    fn it_rejects_missing_with() {
        let json = r#"{
            "description": "No attributes"
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(result.is_err(), "Should reject object without 'with'");
    }

    #[dialog_common::test]
    fn it_rejects_flat_format() {
        // Pre-wrapper format: attributes at top level instead of under "with"
        let json = r#"{
            "name": {
                "the": "user/name",
                "description": "User's name",
                "as": "text:"
            }
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(
            result.is_err(),
            "Should reject flat format (no 'with' wrapper)"
        );
    }

    #[dialog_common::test]
    fn it_rejects_with_as_array() {
        let json = r#"{
            "with": [
                { "the": "user/name" }
            ]
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(result.is_err(), "Should reject 'with' as array");
    }

    #[dialog_common::test]
    fn it_rejects_with_as_string() {
        let json = r#"{
            "with": "user/name"
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(result.is_err(), "Should reject 'with' as string");
    }

    #[dialog_common::test]
    fn it_rejects_attribute_missing_the() {
        let json = r#"{
            "with": {
                "name": {
                    "description": "Missing the field",
                    "as": "text:"
                }
            }
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(
            result.is_err(),
            "Should reject attribute without required 'the'"
        );
    }

    #[dialog_common::test]
    fn it_rejects_description_as_number() {
        let json = r#"{
            "description": 42,
            "with": {
                "name": { "the": "user/name" }
            }
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(result.is_err(), "Should reject non-string description");
    }

    #[dialog_common::test]
    fn it_rejects_the_without_slash() {
        let json = r#"{
            "with": {
                "name": {
                    "the": "invalid",
                    "as": "text:"
                }
            }
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(
            result.is_err(),
            "Should reject 'the' without domain/name format"
        );
    }

    #[dialog_common::test]
    fn it_rejects_invalid_cardinality() {
        let json = r#"{
            "with": {
                "tags": {
                    "the": "post/tags",
                    "cardinality": "several"
                }
            }
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(result.is_err(), "Should reject invalid cardinality value");
    }

    #[dialog_common::test]
    fn it_rejects_empty_object() {
        let json = r#"{}"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(result.is_err(), "Should reject empty object");
    }

    /// A concept must have at least one required (`with`) attribute.
    /// An empty `with` map describes a concept every entity trivially
    /// matches (the same degenerate shape as a concept with no
    /// attributes at all), so the parse layer rejects it.
    #[dialog_common::test]
    fn it_rejects_empty_with_at_parse() {
        let json = r#"{
            "with": {}
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(
            result.is_err(),
            "Should reject a concept whose `with` map is empty"
        );
    }

    /// A concept whose every attribute is optional is just as
    /// degenerate: with no required attribute, the rule body binds
    /// nothing that constrains the entity, so every entity matches.
    /// Rejected at the parse layer.
    #[dialog_common::test]
    fn it_rejects_all_optional_concept_at_parse() {
        let json = r#"{
            "with": {
                "bio": { "the": "user/bio", "as": "text:", "optional": true }
            }
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(
            result.is_err(),
            "Should reject a concept with no required attributes \
             (every `with` entry flagged optional)"
        );
    }

    #[dialog_common::test]
    fn it_accepts_optional_field() {
        let json = r#"{
            "with": {
                "name": { "the": "user/name", "as": "text:" },
                "bio": { "the": "user/bio", "as": "text:", "optional": true }
            }
        }"#;

        let concept: ConceptDescriptor =
            serde_json::from_str(json).expect("Should accept an optional field");

        assert_eq!(concept.with().iter().count(), 2);

        let bio = concept
            .with()
            .iter()
            .find(|(name, _)| *name == "bio")
            .map(|(_, field)| field)
            .expect("bio field present");
        assert!(bio.is_optional(), "bio must be optional");

        let name = concept
            .with()
            .iter()
            .find(|(name, _)| *name == "name")
            .map(|(_, field)| field)
            .expect("name field present");
        assert!(!name.is_optional(), "name must be required");
    }

    #[dialog_common::test]
    fn it_validates_optional_field_on_parse() {
        let json = r#"{
            "with": {
                "name": { "the": "user/name", "as": "text:" },
                "bio": { "the": "invalid", "optional": true }
            }
        }"#;

        let result = serde_json::from_str::<ConceptDescriptor>(json);
        assert!(
            result.is_err(),
            "Should validate optional attributes the same as required ones"
        );
    }

    /// A required-only concept must serialize with no `optional`
    /// keys anywhere, byte-compatible with the pre-optionality
    /// encoding. There is no separate top-level `maybe` block either.
    #[dialog_common::test]
    fn it_omits_optional_flag_for_required_fields() {
        let concept = ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("user/name"),
                "User's name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        let json = serde_json::to_string(&concept).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");

        assert!(
            parsed.get("maybe").is_none(),
            "There is no top-level 'maybe' block"
        );

        let with = parsed["with"].as_object().expect("Should have 'with'");
        for (field_name, attr) in with {
            assert!(
                attr.as_object()
                    .expect("attribute is an object")
                    .get("optional")
                    .is_none(),
                "Required field '{field_name}' must omit the 'optional' key"
            );
        }
    }

    /// An optional field round-trips, carrying `"optional": true` on
    /// the wire and parsing back as optional.
    #[dialog_common::test]
    fn it_round_trips_an_optional_field() {
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("user/name"),
                    "User's name",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "bio".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("user/bio"),
                    "User's bio",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
        ])
        .unwrap();

        let json = serde_json::to_string(&concept).expect("Should serialize");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("Should parse");

        let with = parsed["with"].as_object().expect("Should have 'with'");
        assert_eq!(
            with["bio"]["optional"],
            serde_json::json!(true),
            "Optional field must carry 'optional': true"
        );
        assert!(
            with["name"].as_object().unwrap().get("optional").is_none(),
            "Required field must omit 'optional'"
        );

        let round_tripped: ConceptDescriptor =
            serde_json::from_str(&json).expect("Should deserialize");
        assert_eq!(round_tripped.this(), concept.this());

        let bio = round_tripped
            .with()
            .iter()
            .find(|(name, _)| *name == "bio")
            .map(|(_, field)| field)
            .expect("bio present");
        assert!(bio.is_optional());
    }

    #[dialog_common::test]
    fn it_strips_raw_identifier_prefix_from_concept_field_names() {
        #[derive(Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("dialog.test")]
        pub struct TypeAttr(pub String);

        #[derive(Concept, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
        pub struct Sample {
            pub this: Entity,
            /// `type` is a Rust keyword so the field has to be written
            /// `r#type`, but the descriptor's `with` map key must be
            /// the cooked name `"type"`, not `"r#type"`.
            pub r#type: TypeAttr,
        }

        let descriptor: ConceptDescriptor = Sample::descriptor().clone();

        // Round-trip the descriptor through JSON and assert the field
        // key in the `with` map is `type`, not `r#type`.
        let json = serde_json::to_value(&descriptor).expect("serialize");
        let with = json["with"].as_object().expect("with map");

        assert!(
            with.contains_key("type"),
            "descriptor should expose `type`, got keys: {:?}",
            with.keys().collect::<Vec<_>>()
        );
        assert!(
            !with.contains_key("r#type"),
            "descriptor should NOT expose raw-ident `r#type`",
        );

        let round_tripped: ConceptDescriptor = serde_json::from_value(json).expect("deserialize");
        assert_eq!(
            round_tripped.this(),
            descriptor.this(),
            "JSON round-trip must preserve the concept's content hash"
        );
    }

    #[dialog_common::test]
    #[allow(nonstandard_style)]
    fn it_kebab_cases_concept_field_names() {
        // The descriptor's `with` map keys follow the formal-notation
        // convention: lower-case kebab. snake_case, camelCase, and
        // PascalCase field names all collapse to kebab-case. A field
        // already in single-word lower form is unchanged.

        #[derive(Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("dialog.test")]
        pub struct A(pub String);

        #[derive(Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("dialog.test")]
        pub struct B(pub String);

        #[derive(Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("dialog.test")]
        pub struct C(pub String);

        #[derive(Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("dialog.test")]
        pub struct D(pub String);

        #[derive(Concept, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
        pub struct Sample {
            pub this: Entity,
            /// snake_case → kebab
            pub display_name: A,
            /// camelCase → kebab
            pub firstName: B,
            /// PascalCase → kebab
            pub LastName: C,
            /// already lowercase single-word → unchanged
            pub email: D,
        }

        let descriptor: ConceptDescriptor = Sample::descriptor().clone();

        let json = serde_json::to_value(&descriptor).expect("serialize");
        let with = json["with"].as_object().expect("with map");
        let keys: Vec<&String> = with.keys().collect();

        for expected in ["display-name", "first-name", "last-name", "email"] {
            assert!(
                with.contains_key(expected),
                "descriptor should expose `{expected}`, got keys: {keys:?}",
            );
        }
        for unexpected in ["display_name", "firstName", "LastName"] {
            assert!(
                !with.contains_key(unexpected),
                "descriptor should NOT expose raw `{unexpected}`",
            );
        }

        let round_tripped: ConceptDescriptor = serde_json::from_value(json).expect("deserialize");
        assert_eq!(
            round_tripped.this(),
            descriptor.this(),
            "JSON round-trip must preserve the concept's content hash"
        );
    }

    /// Marking a field optional changes the concept's identity, but a
    /// required-only concept hashes exactly as it would have before
    /// optionality existed: building the same attribute as required
    /// yields the same `this`/`hash`, while flipping it to optional
    /// changes both.
    #[dialog_common::test]
    fn it_hashes_optionality_into_identity() {
        let name_attr = || {
            AttributeDescriptor::new(
                the!("user/name"),
                "User's name",
                Cardinality::One,
                Some(Type::String),
            )
        };
        let bio_attr = || {
            AttributeDescriptor::new(
                the!("user/bio"),
                "User's bio",
                Cardinality::One,
                Some(Type::String),
            )
        };

        // Two required-only concepts built from the same attributes
        // are identical, regardless of construction path.
        let required_array =
            ConceptDescriptor::try_from([("name", name_attr()), ("bio", bio_attr())]).unwrap();
        let required_fields = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(name_attr()),
            ),
            (
                "bio".to_string(),
                ConceptFieldDescriptor::required(bio_attr()),
            ),
        ])
        .unwrap();
        assert_eq!(
            required_array.reference(),
            required_fields.reference(),
            "required-only concept identity is independent of construction path"
        );

        // Flipping `bio` to optional changes the identity.
        let with_optional = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(name_attr()),
            ),
            (
                "bio".to_string(),
                ConceptFieldDescriptor::optional(bio_attr()),
            ),
        ])
        .unwrap();
        assert_ne!(
            required_array.reference(),
            with_optional.reference(),
            "marking a field optional must change the concept's hash"
        );
        assert_ne!(
            required_array.this(),
            with_optional.this(),
            "marking a field optional must change the concept's URI"
        );
    }

    /// Helpers shared by the conformance tests below.
    fn badge_target() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "badge",
            AttributeDescriptor::new(
                the!("employee/badge"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap()
    }

    fn manager_attr(content: Option<Type>) -> AttributeDescriptor {
        AttributeDescriptor::new(the!("person/manager"), "", Cardinality::One, content)
    }

    /// Only entity-valued attributes can conform to a concept.
    #[dialog_common::test]
    fn it_rejects_non_entity_conformance() {
        let result =
            ConceptFieldDescriptor::conforming(manager_attr(Some(Type::String)), badge_target());
        match result {
            Err(crate::TypeError::NonEntityConformance { the, .. }) => {
                assert_eq!(the, "person/manager");
            }
            other => panic!("expected NonEntityConformance, got {other:?}"),
        }

        let untyped = ConceptFieldDescriptor::conforming(manager_attr(None), badge_target());
        assert!(
            untyped.is_err(),
            "an attribute without a declared value type cannot conform"
        );
    }

    /// The wire path enforces the same invariants: a conforming
    /// field that is optional, or not entity-valued, fails to parse.
    #[dialog_common::test]
    fn it_validates_conformance_on_the_wire() {
        let target = serde_json::to_value(badge_target()).unwrap();

        let optional = serde_json::json!({
            "with": {
                "name": { "the": "person/name", "as": "text:" },
                "manager": {
                    "the": "person/manager",
                    "as": "entity:",
                    "optional": true,
                    "conforms": target,
                }
            }
        });
        assert!(
            serde_json::from_value::<ConceptDescriptor>(optional).is_err(),
            "optional conformance is absence-over-IDB; rejected until stratification"
        );

        let non_entity = serde_json::json!({
            "with": {
                "name": { "the": "person/name", "as": "text:" },
                "manager": {
                    "the": "person/manager",
                    "as": "text:",
                    "conforms": target,
                }
            }
        });
        assert!(
            serde_json::from_value::<ConceptDescriptor>(non_entity).is_err(),
            "a conforming field must be entity-valued"
        );
    }

    /// A conforming field round-trips through JSON, carrying the
    /// full target descriptor under `conforms`; plain fields stay
    /// free of the key.
    #[dialog_common::test]
    fn it_round_trips_a_conforming_field() {
        let target = badge_target();
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "manager".to_string(),
                ConceptFieldDescriptor::conforming(
                    manager_attr(Some(Type::Entity)),
                    target.clone(),
                )
                .unwrap(),
            ),
        ])
        .unwrap();

        let json = serde_json::to_value(&concept).expect("serialize");
        let with = json["with"].as_object().expect("with map");
        assert!(
            with["manager"]["conforms"].is_object(),
            "conforming field carries the target descriptor"
        );
        assert!(
            with["name"].as_object().unwrap().get("conforms").is_none(),
            "plain field omits the key"
        );

        let back: ConceptDescriptor = serde_json::from_value(json).expect("deserialize");
        assert_eq!(back.this(), concept.this());
        let manager = back
            .with()
            .iter()
            .find(|(name, _)| *name == "manager")
            .map(|(_, field)| field)
            .expect("manager present");
        assert_eq!(
            manager.conforms().map(|c| c.this()),
            Some(target.this()),
            "the target survives the round-trip"
        );
    }

    /// Conformance participates in the concept's identity by the
    /// target's URI: tagging a field changes the hash, and the hash
    /// depends on the target's identity rather than its embedding.
    #[dialog_common::test]
    fn it_hashes_conformance_into_identity() {
        let plain = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "manager".to_string(),
                ConceptFieldDescriptor::required(manager_attr(Some(Type::Entity))),
            ),
        ])
        .unwrap();

        let conforming = |target: ConceptDescriptor| {
            ConceptDescriptor::try_from(vec![
                (
                    "name".to_string(),
                    ConceptFieldDescriptor::required(AttributeDescriptor::new(
                        the!("person/name"),
                        "",
                        Cardinality::One,
                        Some(Type::String),
                    )),
                ),
                (
                    "manager".to_string(),
                    ConceptFieldDescriptor::conforming(manager_attr(Some(Type::Entity)), target)
                        .unwrap(),
                ),
            ])
            .unwrap()
        };

        let a = conforming(badge_target());
        assert_ne!(
            plain.reference(),
            a.reference(),
            "tagging a field with conformance changes the identity"
        );

        // The same target built independently hashes identically, so
        // the concept identity is a function of the target's URI.
        let b = conforming(badge_target());
        assert_eq!(a.reference(), b.reference());
        assert_eq!(a.this(), b.this());
    }

    /// A concept is referenced as a map from its attributes' references
    /// to each field's options, so it depends on its attributes and its
    /// conformance targets only through their references: the same
    /// whether they are embedded or linked. Field names do not enter it.
    #[dialog_common::test]
    fn it_references_a_concept_through_its_parts_references() {
        let bio =
            AttributeDescriptor::new(the!("person/bio"), "", Cardinality::One, Some(Type::String));
        let name = AttributeDescriptor::new(
            the!("person/name"),
            "",
            Cardinality::One,
            Some(Type::String),
        );
        let target = badge_target();
        let concept = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(name.clone()),
            ),
            (
                "bio".to_string(),
                ConceptFieldDescriptor::optional(bio.clone()),
            ),
            (
                "manager".to_string(),
                ConceptFieldDescriptor::conforming(
                    manager_attr(Some(Type::Entity)),
                    target.clone(),
                )
                .unwrap(),
            ),
        ])
        .unwrap();

        let expected = CONCEPT.map([
            (name.reference(), ReferenceType::MAP.map([])),
            (
                bio.reference(),
                ReferenceType::MAP.map([(field::OPTIONAL, field::TRUE)]),
            ),
            (
                manager_attr(Some(Type::Entity)).reference(),
                ReferenceType::MAP.map([(field::CONFORMS, target.reference())]),
            ),
        ]);
        assert_eq!(concept.reference(), expected);
        assert_eq!(concept.this(), identity::entity("concept:", expected));

        // Other field names, same concept.
        let renamed = ConceptDescriptor::try_from(vec![(
            "full_name".to_string(),
            ConceptFieldDescriptor::required(name.clone()),
        )])
        .unwrap();
        let original = ConceptDescriptor::try_from(vec![(
            "name".to_string(),
            ConceptFieldDescriptor::required(name),
        )])
        .unwrap();
        assert_eq!(renamed.reference(), original.reference());
    }

    /// `From<&ConceptDescriptor> for Schema` lifts a typed
    /// attribute's content_type into the unified `type_system::Type`.
    #[dialog_common::test]
    fn schema_from_concept_uses_unified_type() {
        let descriptor = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let schema = Schema::from(&descriptor);
        let name = schema.get("name").expect("name field present");
        let content = name.content_type().expect("content_type present");
        assert!(!content.is_optional());
        assert_eq!(content.as_value_type(), Some(Type::String));
    }

    /// An attribute descriptor with `None` content type produces
    /// a Field with `None` content_type: unknown.
    #[dialog_common::test]
    fn schema_from_concept_untyped_attribute_produces_none() {
        let descriptor = ConceptDescriptor::try_from(vec![(
            "tag",
            AttributeDescriptor::new(the!("misc/tag"), "", Cardinality::One, None),
        )])
        .unwrap();
        let schema = Schema::from(&descriptor);
        let tag = schema.get("tag").expect("tag field present");
        assert!(tag.content_type().is_none());
    }

    /// An optional (`maybe`) field's schema slot is set-widened: the
    /// concept yields `Absent` for it when the entity lacks the
    /// fact, so a consuming rule's TypeEnv must see `Nothing` in
    /// the slot's content type. Required siblings stay scalar.
    #[dialog_common::test]
    fn schema_from_concept_widens_optional_fields() {
        let descriptor = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "nickname".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("person/nickname"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "tag".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    the!("misc/tag"),
                    "",
                    Cardinality::One,
                    None,
                )),
            ),
        ])
        .unwrap();
        let schema = Schema::from(&descriptor);

        let name = schema.get("name").expect("name field present");
        assert!(
            !name.content_type().expect("name kind").is_optional(),
            "required field stays scalar"
        );

        let nickname = schema.get("nickname").expect("nickname field present");
        let nickname_kind = nickname.content_type().expect("nickname kind");
        assert!(
            nickname_kind.is_optional(),
            "optional field is set-widened at the boundary"
        );
        assert!(
            nickname_kind.primitive_part().contains(Type::String),
            "widening preserves the declared value type"
        );

        let tag = schema.get("tag").expect("tag field present");
        assert!(
            tag.content_type().expect("tag kind").is_optional(),
            "an untyped optional field widens the full value set"
        );
    }

    /// A conforming field's schema slot carries the conformance
    /// refinement, so consuming rules see which concept the entity
    /// must satisfy.
    #[dialog_common::test]
    fn schema_from_concept_stamps_conformance() {
        use crate::type_system::ConceptRef;

        let target = badge_target();
        let descriptor = ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    the!("person/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "manager".to_string(),
                ConceptFieldDescriptor::conforming(
                    manager_attr(Some(Type::Entity)),
                    target.clone(),
                )
                .unwrap(),
            ),
        ])
        .unwrap();

        let schema = Schema::from(&descriptor);
        let manager = schema.get("manager").expect("manager field present");
        let kind = manager.content_type().expect("typed slot");
        assert_eq!(kind.primitive_part().as_singleton(), Some(Type::Entity));
        assert!(
            kind.refinement()
                .expect("refined")
                .conforms
                .contains(&ConceptRef(target.this().to_string())),
            "the slot kind names the target concept"
        );
    }

    /// The synthesized `this` field always declares
    /// a singleton primitive over `Entity`.
    #[dialog_common::test]
    fn schema_from_concept_synthesizes_this_as_entity() {
        let descriptor = ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();
        let schema = Schema::from(&descriptor);
        let this = schema.get("this").expect("this field present");
        let content = this.content_type().expect("entity kind present");
        assert_eq!(content.as_value_type(), Some(Type::Entity));
    }

    #[dialog_common::test]
    fn it_carries_the_concept_doc_comment_into_the_descriptor() {
        // The `#[derive(Concept)]` macro captures the struct doc
        // comment for the `Concept::description` trait method. The
        // `From`-built descriptor must carry the same text: a
        // `concept:` query reads the descriptor, so without this
        // the description never reaches a consumer.

        #[derive(Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("dialog.test")]
        pub struct Title(pub String);

        /// A cooking recipe.
        #[derive(Concept, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
        pub struct Recipe {
            pub this: Entity,
            /// The recipe's title.
            pub title: Title,
        }

        let descriptor: ConceptDescriptor = Recipe::descriptor().clone();

        assert_eq!(
            descriptor.description(),
            Some("A cooking recipe."),
            "the descriptor must carry the struct doc comment",
        );
        // The trait method and the descriptor are two paths off
        // the same doc comment; they must agree.
        assert_eq!(descriptor.description(), Some(Recipe::description()));

        // The description has to survive the JSON round-trip a
        // `concept:` query serializes the descriptor through.
        let json = serde_json::to_value(&descriptor).expect("serialize");
        assert_eq!(json["description"], serde_json::json!("A cooking recipe."));
        let round_tripped: ConceptDescriptor = serde_json::from_value(json).expect("deserialize");
        assert_eq!(round_tripped.description(), descriptor.description());
    }

    #[dialog_common::test]
    fn it_leaves_description_none_for_an_undocumented_concept() {
        // A struct with no doc comment yields an empty
        // description; `with_description` treats that as absent so
        // no blank `description` field is serialized.

        #[derive(Attribute, Clone, PartialEq, Eq, PartialOrd, Ord)]
        #[domain("dialog.test")]
        pub struct Title(pub String);

        #[derive(Concept, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
        pub struct Recipe {
            pub this: Entity,
            /// The recipe's title.
            pub title: Title,
        }

        let descriptor: ConceptDescriptor = Recipe::descriptor().clone();

        assert_eq!(descriptor.description(), None);
        let json = serde_json::to_value(&descriptor).expect("serialize");
        assert!(
            json.get("description").is_none(),
            "an empty description must not serialize a blank field",
        );
    }

    #[dialog_common::test]
    fn it_sets_the_description_via_with_description() {
        let descriptor = ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("user/name"),
                "User's name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap();

        // `From<[..]>` leaves `description` as `None`.
        assert_eq!(descriptor.description(), None);

        let described = descriptor.clone().with_description("A user account.");
        assert_eq!(described.description(), Some("A user account."));

        // An empty string is treated as absent.
        assert_eq!(described.with_description("").description(), None);
    }

    /// Rows of one query, each a pair of values under `left` and
    /// `right`: two of them equal exactly when their values are, as a
    /// [`Value`] compares (a float by its bits, so `NaN` equals `NaN` and
    /// `0.0` is not `-0.0`). A value is `None` for an operand left
    /// absent.
    fn conclusions(values: &[Option<Value>]) -> Result<Vec<ConceptConclusion>, Box<dyn Error>> {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::var("this"));
        terms.insert("left".to_string(), Term::var("left"));
        terms.insert("right".to_string(), Term::var("right"));
        let query = ConceptQuery {
            terms,
            predicate: ConceptDescriptor::try_from([
                (
                    "left",
                    AttributeDescriptor::new(the!("pair/left"), "", Cardinality::One, None),
                ),
                (
                    "right",
                    AttributeDescriptor::new(the!("pair/right"), "", Cardinality::One, None),
                ),
            ])?,
        };
        let entities: [Entity; 2] = ["id:pair-a".parse()?, "id:pair-b".parse()?];
        let mut rows = Vec::new();
        for this in &entities {
            for left in values {
                for right in values {
                    let mut source = Match::new();
                    source.bind(&Term::var("this"), Value::Entity(this.clone()))?;
                    for (operand, value) in [("left", left), ("right", right)] {
                        match value {
                            Some(value) => source.bind(&Term::var(operand), value.clone())?,
                            None => source.bind_absent(&Term::var(operand))?,
                        }
                    }
                    rows.push(query.realize(source)?);
                }
            }
        }
        Ok(rows)
    }

    /// A conclusion's fingerprint keeps the contract of
    /// [`Conclusion::fingerprint`]: two rows that compare equal return
    /// the same one. Every pair of rows of two entities, each holding two
    /// operands drawn from values of every kind (floats that compare
    /// unequal as `f64` would not, and equal where `f64` would not,
    /// composites, records, symbols, entities, absent), is checked; the
    /// values are listed twice, so equal rows built apart are among them.
    #[dialog_common::test]
    fn equal_conclusions_have_one_fingerprint() -> Result<(), Box<dyn Error>> {
        let composite = |items: Vec<Value>| -> Result<Value, Box<dyn Error>> {
            Ok(Value::Composite(dialog_corpus::Composite::tuple(items)?))
        };
        let kinds = vec![
            None,
            Some(Value::Float(0.0)),
            Some(Value::Float(-0.0)),
            Some(Value::Float(f64::NAN)),
            Some(Value::Float(-f64::NAN)),
            Some(Value::Float(1.5)),
            Some(Value::UnsignedInt(3)),
            Some(Value::SignedInt(-3)),
            Some(Value::Boolean(true)),
            Some(Value::String("3".into())),
            Some(Value::Bytes(vec![3])),
            Some(Value::Record(vec![0xA1, 3])),
            Some(Value::Symbol(
                "pair/left".parse::<dialog_corpus::Relation>()?,
            )),
            Some(Value::Entity("id:pair-a".parse()?)),
            Some(composite(vec![Value::UnsignedInt(3), Value::Float(3.0)])?),
            Some(composite(vec![Value::Float(-0.0)])?),
        ];
        let twice: Vec<Option<Value>> = kinds.iter().chain(&kinds).cloned().collect();
        let rows = conclusions(&twice)?;
        let mut equal = 0;
        for a in &rows {
            assert!(a.fingerprint().is_some(), "{a:?}");
            for b in &rows {
                if a == b {
                    equal += 1;
                    assert_eq!(a.fingerprint(), b.fingerprint(), "{a:?} and {b:?}");
                }
            }
        }
        assert!(
            equal > rows.len(),
            "rows equal to rows built apart are among them"
        );
        Ok(())
    }
}
