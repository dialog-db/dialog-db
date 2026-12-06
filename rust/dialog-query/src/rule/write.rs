//! A rule's head: a set of writes.
//!
//! A rule is one body and a set of writes. Each write is a fact pattern
//! over the body's variables: the attribute it writes (with the layer it
//! lands in, its type and its cardinality), the entity it is about, the
//! value it holds, and for a keyed collection the key of its entry. Each
//! write has its own entity term, any variable the body binds or a
//! constant entity, so one rule may write about several entities.
//!
//! A deductive rule concludes its writes ([`Writes::assert`] only): they
//! hold while the body's match holds and are never kept. An inductive
//! rule asserts some and retracts others when a match comes to hold:
//! every write of one match lands in one commit, the retractions first,
//! so a fact one match both retracts and asserts is asserted.
//!
//! The stored forms are
//!
//! ```text
//! { "deduce": { "when": [...], "unless": [...], "assert": [write, ...] } }
//! { "induce": { "when": [...], "unless": [...], "assert": [...], "retract": [...] } }
//! ```
//!
//! with a write spelled `{ "attribute": <attribute>, "of": term, "is":
//! term, "key"?: term, "optional"?: true }`. The writes are a set: two
//! rules whose writes were given in another order are one rule (see
//! [`canonical`](crate::rule::canonical)).
//!
//! A rule written against a concept (`DeductiveRule::new`,
//! `InductiveRule::new`) is a set of writes of one entity, `this`: one
//! write per field, its value the field's variable.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::attribute::{AttributeDescriptor, The};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::corpus::{Entity, Value};
use crate::error::TypeError;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::{DeductiveRule, InductiveRule, RuleKind};
use crate::term::Term;
use crate::types::Any;

/// What a write does with its fact when an inductive rule fires: assert
/// it into the next state, or retract it from it. A deductive rule's
/// writes all assert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum Polarity {
    /// The fact is asserted.
    #[default]
    Assert,
    /// The fact is retracted.
    Retract,
}

/// One fact a rule writes: a fact pattern over the body's variables.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Write {
    /// The attribute written: its relation, type, cardinality, and the
    /// layer the fact lands in (`in:`), a constant or a body variable.
    pub attribute: AttributeDescriptor,
    /// The entity the fact is about: a body variable or an entity.
    pub of: Term<Any>,
    /// The value: a body variable or a constant.
    pub is: Term<Any>,
    /// The key of the entry, for a write into a keyed collection: a body
    /// variable or a text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<Term<Any>>,
    /// Whether the write is made only where the body binds its value: a
    /// value the body may leave absent writes nothing there.
    #[serde(default, skip_serializing_if = "is_false")]
    pub optional: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl Write {
    /// A write of `attribute` about `of` holding `is`.
    pub fn new(
        attribute: AttributeDescriptor,
        of: impl Into<Term<Any>>,
        is: impl Into<Term<Any>>,
    ) -> Self {
        Write {
            attribute,
            of: of.into(),
            is: is.into(),
            key: None,
            optional: false,
        }
    }

    /// This write into the entry of a keyed collection named by `key`.
    pub fn keyed(mut self, key: impl Into<Term<Any>>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// This write, made only where the body binds its value.
    pub fn optional(mut self) -> Self {
        self.optional = true;
        self
    }

    /// The relation written.
    pub fn the(&self) -> &The {
        self.attribute.the()
    }

    /// The layer the write lands in, when it names one.
    pub fn layer(&self) -> Option<&Term<Entity>> {
        self.attribute.layer()
    }

    /// The write as a concept field: the attribute, optional or not.
    pub fn field(&self) -> ConceptFieldDescriptor {
        if self.optional {
            ConceptFieldDescriptor::optional(self.attribute.clone())
        } else {
            ConceptFieldDescriptor::required(self.attribute.clone())
        }
    }

    /// Every variable the write names: its entity, value and key, and
    /// the variable its layer is, in that order.
    pub fn variables(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        for term in [Some(&self.of), Some(&self.is), self.key.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some(name) = term.name() {
                names.push(name);
            }
        }
        if let Some(name) = self.layer().and_then(Term::name) {
            names.push(name);
        }
        names
    }

    /// The write with its descriptions dropped: no part of any identity.
    pub(crate) fn without_description(&self) -> Self {
        Write {
            attribute: self.attribute.without_description(),
            ..self.clone()
        }
    }

    /// Refuse a write whose terms no write can hold.
    fn check(&self) -> Result<(), TypeError> {
        let the = || self.the().to_string();
        match &self.of {
            Term::Variable { name: Some(_), .. } | Term::Constant(Value::Entity(_)) => {}
            other => {
                return Err(TypeError::WriteTerm {
                    the: the(),
                    slot: "of".into(),
                    term: other.to_string(),
                    expected: "variable or entity".into(),
                });
            }
        }
        if self.is.is_blank() {
            return Err(TypeError::WriteTerm {
                the: the(),
                slot: "is".into(),
                term: self.is.to_string(),
                expected: "variable or constant".into(),
            });
        }
        match (self.the(), &self.key) {
            (The::Relation(_), None) => {}
            (The::Relation(_), Some(_)) => {
                return Err(TypeError::WriteKey {
                    the: the(),
                    reason: "names a key, and a relation has none".into(),
                });
            }
            (The::Collection { .. }, None) => {
                return Err(TypeError::WriteKey {
                    the: the(),
                    reason: "names no key, and every entry of a collection needs one".into(),
                });
            }
            (The::Collection { .. }, Some(key)) => match key {
                Term::Variable { name: Some(_), .. } | Term::Constant(Value::String(_)) => {}
                other => {
                    return Err(TypeError::WriteTerm {
                        the: the(),
                        slot: "key".into(),
                        term: other.to_string(),
                        expected: "variable or text".into(),
                    });
                }
            },
        }
        Ok(())
    }
}

/// A rule's head: the facts it asserts and the facts it retracts.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Writes {
    /// The facts asserted (concluded, for a deductive rule).
    pub assert: Vec<Write>,
    /// The facts retracted. Only an inductive rule retracts.
    pub retract: Vec<Write>,
}

impl Writes {
    /// A head asserting `writes`.
    pub fn asserting(writes: impl IntoIterator<Item = Write>) -> Self {
        Writes {
            assert: writes.into_iter().collect(),
            retract: Vec::new(),
        }
    }

    /// A head retracting `writes`.
    pub fn retracting(writes: impl IntoIterator<Item = Write>) -> Self {
        Writes {
            assert: Vec::new(),
            retract: writes.into_iter().collect(),
        }
    }

    /// The writes a rule concluding `concept` makes under `polarity`:
    /// one per field, about `this`, holding the field's variable, the
    /// entry of a collection field keyed by its key operand.
    pub fn of_concept(concept: &ConceptDescriptor, polarity: Polarity) -> Self {
        let writes = concept.with().iter().map(|(name, field)| Write {
            attribute: field.descriptor().clone(),
            of: Term::var("this"),
            is: Term::var(name),
            key: matches!(field.the(), The::Collection { .. })
                .then(|| Term::var(The::key_operand(name))),
            optional: field.is_optional(),
        });
        match polarity {
            Polarity::Assert => Writes::asserting(writes),
            Polarity::Retract => Writes::retracting(writes),
        }
    }

    /// Every write with its polarity: the retractions first, as a match
    /// writes them.
    pub fn iter(&self) -> impl Iterator<Item = (Polarity, &Write)> {
        self.retract
            .iter()
            .map(|write| (Polarity::Retract, write))
            .chain(self.assert.iter().map(|write| (Polarity::Assert, write)))
    }

    /// How many writes there are.
    pub fn len(&self) -> usize {
        self.assert.len() + self.retract.len()
    }

    /// Whether the head writes nothing.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The polarity every write shares, when they share one.
    pub fn polarity(&self) -> Option<Polarity> {
        match (self.assert.is_empty(), self.retract.is_empty()) {
            (false, true) => Some(Polarity::Assert),
            (true, false) => Some(Polarity::Retract),
            _ => None,
        }
    }

    /// Every variable the writes name.
    pub fn variables(&self) -> BTreeSet<String> {
        self.iter()
            .flat_map(|(_, write)| write.variables())
            .map(String::from)
            .collect()
    }

    /// Each write with every term renamed by `rename`.
    pub(crate) fn map_terms(&self, rename: impl Fn(&Term<Any>) -> Term<Any>) -> Self {
        let map = |write: &Write| {
            let mut renamed = write.clone();
            renamed.of = rename(&write.of);
            renamed.is = rename(&write.is);
            renamed.key = write.key.as_ref().map(&rename);
            if let Some(layer) = write.layer() {
                let layer: Term<Any> = layer.clone().into();
                let renamed_layer = rename(&layer);
                if let Ok(layer) = renamed_layer.narrow::<Entity>() {
                    renamed.attribute = renamed.attribute.in_layer(layer);
                }
            }
            renamed
        };
        Writes {
            assert: self.assert.iter().map(map).collect(),
            retract: self.retract.iter().map(map).collect(),
        }
    }

    /// The writes with their descriptions dropped.
    pub(crate) fn without_descriptions(&self) -> Self {
        Writes {
            assert: self.assert.iter().map(Write::without_description).collect(),
            retract: self
                .retract
                .iter()
                .map(Write::without_description)
                .collect(),
        }
    }

    /// Refuse a head no rule of `kind` can have.
    pub(crate) fn check(&self, kind: RuleKind) -> Result<(), TypeError> {
        if self.is_empty() {
            return Err(TypeError::NoWrites);
        }
        if kind == RuleKind::Deductive && !self.retract.is_empty() {
            return Err(TypeError::RetractInDeduction);
        }
        for (_, write) in self.iter() {
            write.check()?;
        }
        Ok(())
    }

    /// The one entity variable every write is about, when the head is a
    /// concept's: every write about one variable, and each value, and each
    /// key of a collection's entry, a variable of its own. Such a head is
    /// a concept's fields, named by their values, each key the key
    /// operand of its field, and the rule is evaluated as one concluding
    /// that concept.
    pub(crate) fn subject(&self) -> Option<&str> {
        let mut subject: Option<&str> = None;
        let mut values: BTreeSet<&str> = BTreeSet::new();
        for (_, write) in self.iter() {
            let of = write.of.name()?;
            if subject.is_some_and(|known| known != of) {
                return None;
            }
            subject = Some(of);
            let is = write.is.name()?;
            if is == of || !values.insert(is) || is.contains('/') {
                return None;
            }
        }
        for (_, write) in self.iter() {
            match (&write.key, write.the()) {
                (None, The::Relation(_)) => {}
                (Some(key), The::Collection { .. }) => {
                    let key = key.name()?;
                    if Some(key) == subject || values.contains(key) {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        // Each key is its own: two entries keyed by one variable are not
        // two fields.
        let keys: Vec<&str> = self
            .iter()
            .filter_map(|(_, write)| write.key.as_ref().and_then(Term::name))
            .collect();
        if keys.iter().collect::<BTreeSet<_>>().len() != keys.len() {
            return None;
        }
        // A layer variable named like the entity or a value would be one
        // operand standing for two things.
        for (_, write) in self.iter() {
            if let Some(layer) = write.layer().and_then(Term::name)
                && (Some(layer) == subject || values.contains(layer) || keys.contains(&layer))
            {
                return None;
            }
        }
        subject
    }

    /// The renaming that makes a head of one subject a concept's
    /// operands: the subject `this`, and each key the key operand of its
    /// value (see [`subject`](Self::subject)).
    pub(crate) fn operands(&self) -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        // A concept's own writes need none: about `this`, no key.
        if self
            .iter()
            .all(|(_, write)| write.of.name() == Some("this") && write.key.is_none())
        {
            return map;
        }
        if let Some(subject) = self.subject() {
            map.insert(subject.to_string(), "this".to_string());
        }
        for (_, write) in self.iter() {
            if let (Some(key), Some(is)) =
                (write.key.as_ref().and_then(Term::name), write.is.name())
            {
                map.insert(key.to_string(), The::key_operand(is));
            }
        }
        map.retain(|from, to| from != to);
        map
    }

    /// The concept a head of one subject concludes: one field per write,
    /// named by its value, read as the write reads it. `None` when the
    /// head is no concept's (see [`subject`](Self::subject)).
    pub(crate) fn concept(&self) -> Option<ConceptDescriptor> {
        self.subject()?;
        let fields: Vec<(String, ConceptFieldDescriptor)> = self
            .iter()
            .map(|(_, write)| {
                (
                    write.is.name().unwrap_or_default().to_string(),
                    write.field(),
                )
            })
            .collect();
        ConceptDescriptor::try_from(fields).ok()
    }

    /// The concept a head is shown as when it is no concept's: one field
    /// per write, each required, named by its place. What it names is the
    /// set of attributes written, so a command's `dialog.concept/transient`
    /// marker and a rule's `dialog.rule/conclusion` index read it as they
    /// read a concept's.
    pub(crate) fn view(&self) -> ConceptDescriptor {
        let fields: Vec<(String, ConceptFieldDescriptor)> = self
            .iter()
            .enumerate()
            .map(|(at, (_, write))| {
                (
                    format!("#{at}"),
                    ConceptFieldDescriptor::required(write.attribute.clone()),
                )
            })
            .collect();
        ConceptDescriptor::try_from(fields).expect("a head that writes has a required field")
    }
}

/// The stored form of a deductive rule: `{ "deduce": { ... } }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeduceDescriptor {
    /// The rule.
    pub deduce: Deduce,
}

/// A deductive rule: its body and the facts it concludes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Deduce {
    /// The positive premises.
    pub when: Vec<Proposition>,
    /// The negated premises.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unless: Vec<Proposition>,
    /// The facts concluded.
    pub assert: Vec<Write>,
}

/// The stored form of an inductive rule: `{ "induce": { ... } }`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InduceDescriptor {
    /// The rule.
    pub induce: Induce,
}

/// An inductive rule: its body, and the facts a match asserts and
/// retracts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Induce {
    /// The positive premises.
    pub when: Vec<Proposition>,
    /// The negated premises.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unless: Vec<Proposition>,
    /// The facts a match asserts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assert: Vec<Write>,
    /// The facts a match retracts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retract: Vec<Write>,
}

/// A canonical body borrowed for its encoding, spelled as
/// [`DeduceDescriptor`] or [`InduceDescriptor`] is (the same keys in the
/// same order), so a body is encoded without copying the rule.
#[derive(Serialize)]
pub(crate) enum Borrowed<'a> {
    #[serde(rename = "deduce")]
    Deduce {
        when: Vec<&'a Proposition>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        unless: Vec<&'a Proposition>,
        assert: &'a [Write],
    },
    #[serde(rename = "induce")]
    Induce {
        when: Vec<&'a Proposition>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        unless: Vec<&'a Proposition>,
        #[serde(skip_serializing_if = "<[Write]>::is_empty")]
        assert: &'a [Write],
        #[serde(skip_serializing_if = "<[Write]>::is_empty")]
        retract: &'a [Write],
    },
}

impl<'a> Borrowed<'a> {
    /// A body of `kind` making `writes` from `premises`.
    pub(crate) fn new(kind: RuleKind, writes: &'a Writes, premises: &'a [Premise]) -> Self {
        let mut when = Vec::with_capacity(premises.len());
        let mut unless = Vec::new();
        for premise in premises {
            match premise {
                Premise::Assert(proposition) => when.push(proposition),
                Premise::Unless(Negation(proposition)) => unless.push(proposition),
            }
        }
        match kind {
            RuleKind::Deductive => Borrowed::Deduce {
                when,
                unless,
                assert: &writes.assert,
            },
            RuleKind::Inductive => Borrowed::Induce {
                when,
                unless,
                assert: &writes.assert,
                retract: &writes.retract,
            },
        }
    }
}

/// The premises of a stored body: `when` asserted, `unless` negated.
fn premises(when: Vec<Proposition>, unless: Vec<Proposition>) -> Vec<Premise> {
    when.into_iter()
        .map(Proposition::conformed)
        .map(Premise::Assert)
        .chain(
            unless
                .into_iter()
                .map(|proposition| Premise::Unless(Negation::not(proposition.conformed()))),
        )
        .collect()
}

/// A body's premises split into `when` and `unless`.
pub(crate) fn split(premises: &[Premise]) -> (Vec<Proposition>, Vec<Proposition>) {
    let mut when = Vec::new();
    let mut unless = Vec::new();
    for premise in premises {
        match premise {
            Premise::Assert(proposition) => when.push(proposition.clone()),
            Premise::Unless(Negation(proposition)) => unless.push(proposition.clone()),
        }
    }
    (when, unless)
}

impl DeduceDescriptor {
    /// The descriptor of a rule concluding `writes` from `premises`.
    pub fn new(writes: Vec<Write>, premises: &[Premise]) -> Self {
        let (when, unless) = split(premises);
        DeduceDescriptor {
            deduce: Deduce {
                when,
                unless,
                assert: writes,
            },
        }
    }

    /// Compile the rule.
    pub fn compile(self) -> Result<DeductiveRule, TypeError> {
        let Deduce {
            when,
            unless,
            assert,
        } = self.deduce;
        DeductiveRule::deduce(assert, premises(when, unless))
    }
}

impl InduceDescriptor {
    /// The descriptor of a rule making `writes` from `premises`.
    pub fn new(writes: Writes, premises: &[Premise]) -> Self {
        let (when, unless) = split(premises);
        InduceDescriptor {
            induce: Induce {
                when,
                unless,
                assert: writes.assert,
                retract: writes.retract,
            },
        }
    }

    /// Compile the rule.
    pub fn compile(self) -> Result<InductiveRule, TypeError> {
        let Induce {
            when,
            unless,
            assert,
            retract,
        } = self.induce;
        InductiveRule::induce(Writes { assert, retract }, premises(when, unless))
    }
}

#[cfg(test)]
mod tests;
