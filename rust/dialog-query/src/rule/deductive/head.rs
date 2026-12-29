//! A rule's heads, one per attribute.
//!
//! A deductive rule concludes a concept, which is a set of attributes.
//! Semantically the rule derives one relation per attribute of that
//! head, all from the same body: an entity either satisfies the body
//! and gets every attribute, or does not and gets none. The engine
//! resolves and evaluates rules in that form, so a concept selecting
//! any of those attributes sees the derivation, whether or not it is
//! the concept the rule was written against.
//!
//! See `notes/attribute-heads.md`.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::iter;

use super::rename::{Rename, fresh_name, rename_premises, rename_term, variables};
use crate::Value;
use crate::attribute::{Cardinality, The};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::{Constraint, Equality, TypeOf};
use crate::error::TypeError;
use crate::negation::Negation;
use crate::parameters::Parameters;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::reduce::{ReduceEntry, ReduceSpec};
use crate::rule::deductive::{DeductiveRule, Origin};
use crate::rule::write::{Polarity, Write, Writes};
use crate::rule::{compile_internal, compile_selective};
use crate::term::Term;
use crate::type_system::{Primitive, Type as Kind, reads_concluded};
use crate::types::Any;
use crate::types::Type as ValueType;

/// One attribute of a rule's head, and the rule re-headed to derive
/// that attribute alone.
#[derive(Debug, Clone, PartialEq)]
pub struct Head {
    /// The head field as the source rule declared it.
    pub field: ConceptFieldDescriptor,
    /// The source rule concluding the attribute concept of `field`,
    /// its body's variables renamed onto that concept's operands.
    pub rule: DeductiveRule,
}

/// Whether `premise` binds a variable to a value that may be missing: an
/// attribute or a field read where it may be, or a member of a record.
fn may_leave_missing(premise: &Premise) -> bool {
    let Premise::Assert(_) = premise else {
        return false;
    };
    let (schema, params) = (premise.schema(), premise.parameters());
    schema.iter().any(|(slot, field)| match params.slot(slot) {
        Some((_, Some(pattern))) => {
            let mut members = HashSet::new();
            pattern.optional_members(&mut members);
            !members.is_empty()
        }
        Some((param, None)) => {
            param.name().is_some() && field.content_type().is_some_and(Kind::is_optional)
        }
        None => false,
    })
}

impl DeductiveRule {
    /// Whether this rule already concludes an attribute concept under
    /// its canonical operand name, in which case it is its own single
    /// head.
    pub fn is_attribute_headed(&self) -> bool {
        matches!(
            self.conclusion().attribute_field(),
            Some((name, _)) if name == ConceptDescriptor::VALUE
        )
    }

    /// The attribute concept this rule derives, when it is
    /// [attribute-headed](Self::is_attribute_headed).
    pub fn derived_attribute(&self) -> Option<&ConceptFieldDescriptor> {
        if self.is_attribute_headed() {
            self.conclusion().attribute_field().map(|(_, field)| field)
        } else {
            None
        }
    }

    /// Whether a read declaring the type `read` over the relation this
    /// head concludes reads it ([`reads_concluded`]): `true` for a rule
    /// that is not one attribute's head, which no type narrows.
    pub fn concludes_for(&self, read: Option<ValueType>) -> bool {
        match self.conclusion().attribute_field() {
            Some((_, field)) => reads_concluded(read, field.content_type()),
            None => true,
        }
    }

    /// This head of one attribute, concluding what it derives of `the`
    /// under the name `the`.
    ///
    /// The relation `l/title` and the entry `title` of the keyed
    /// collection `l` are one fact under two names. A head concluding
    /// entries of `l` is turned to conclude `l/title` by keeping the rows
    /// whose key is `title`; a head concluding `l/title` is turned to
    /// conclude the entries of `l` by giving each row the key `title`. A
    /// turned head shares its source's body as the head it was turned from
    /// does ([`Origin`]). It is made for a read and stored nowhere.
    ///
    /// Where the body reads the one value of the cell the head writes, it
    /// reads it as `the` too, by whichever name it was written: such a rule
    /// may rewrite the value it reads, and the value read and the one it
    /// makes are ranked together only where both are of one name.
    ///
    /// The head as it is where it concludes `the` already and reads nothing
    /// of it by the other name. `None` where
    /// nothing it derives is of `the`: another relation, another key, a key
    /// of the other shape, or a rule that is no head of one attribute.
    pub fn facing(&self, the: &The) -> Result<Option<Self>, TypeError> {
        let Some((name, field)) = self.conclusion().attribute_field() else {
            return Ok(None);
        };
        if field.the() == the {
            return self.reading_itself(the).map(Some);
        }
        let collection = match (field.the(), the) {
            (collection @ The::Collection { .. }, The::Relation(_))
            | (The::Relation(_), collection @ The::Collection { .. }) => collection,
            _ => return Ok(None),
        };
        let relation = match field.the() {
            The::Relation(relation) => relation,
            _ => match the {
                The::Relation(relation) => relation,
                _ => return Ok(None),
            },
        };
        let Some(entry) = relation.as_str().split_once('/').map(|(_, entry)| entry) else {
            return Ok(None);
        };
        // The entry of the collection under that name is this relation, or
        // the name is no key of it.
        if !collection
            .entry(entry)
            .is_ok_and(|at| at.as_str() == relation.as_str())
        {
            return Ok(None);
        }
        let turned = self.reading_itself(the)?;
        let key = The::key_operand(name);
        let entry = entry.to_string();
        let pins = matches!(the, The::Relation(_));
        let origin = match turned.origin() {
            Some(origin) if pins => match &origin.key {
                Some(Term::Constant(Value::String(at))) if *at != entry => return Ok(None),
                _ => Some(Origin {
                    pinned: Some(entry.clone()),
                    ..origin.clone()
                }),
            },
            Some(origin) => Some(Origin {
                key: Some(Term::Constant(Value::String(entry.clone()))),
                ..origin.clone()
            }),
            None => None,
        };

        let mut premises: Vec<Premise> = turned.analysis().premises().cloned().collect();
        let mut descriptor = field.descriptor().clone().named(the.clone());
        if !pins {
            // The body may name a variable of its own as the key's operand
            // is named: it moves aside.
            let taken = variables(&premises);
            if taken.contains(&key) {
                let mut map = Rename::new();
                map.insert(key.clone(), fresh_name(&key, &taken, &map));
                premises = rename_premises(&premises, &map)?;
                if let Some(layer) = descriptor.layer().map(|layer| rename_term(layer, &map)) {
                    descriptor = descriptor.in_layer(layer);
                }
            }
        }
        premises.push(Premise::Assert(Proposition::Constraint(
            Constraint::Equality(Equality::new(
                Term::<Any>::var(&key),
                Term::Constant(Value::String(entry)),
            )),
        )));
        let conclusion =
            ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(descriptor));
        let reduce: Vec<(String, ReduceSpec)> = self
            .reduce()
            .iter()
            .map(|entry| (entry.field.clone(), ReduceSpec::from(entry)))
            .collect();
        let turned = match reduce.is_empty() {
            true => compile_internal::<DeductiveRule>(conclusion, premises)?,
            false => compile_selective::<DeductiveRule>(conclusion, premises, reduce)?,
        };
        let turned = turned.turned_from(self.judged_as());
        Ok(Some(match origin {
            Some(origin) => turned.with_origin(origin),
            None => turned,
        }))
    }

    /// This head with every read of the one value of the cell it writes made
    /// by the name `the`, one of the two of the fact (see
    /// [`facing`](Self::facing)). The head as it is where it reads none by
    /// the other.
    fn reading_itself(&self, the: &The) -> Result<Self, TypeError> {
        let Some((name, field)) = self.conclusion().attribute_field() else {
            return Ok(self.clone());
        };
        let operand = Term::<Any>::var(The::key_operand(name));
        // The key it concludes at, in the words of the body the read is of.
        let key = match (field.the(), self.origin()) {
            (The::Relation(_), _) => None,
            (_, Some(origin)) => origin.key.as_ref(),
            (_, None) => Some(&operand),
        };
        let entry = match (field.the(), the, key) {
            (The::Relation(relation), ..) | (_, The::Relation(relation), _) => {
                let relation = relation.as_str();
                relation.split_once('/').map(|(_, entry)| entry)
            }
            (_, _, Some(Term::Constant(Value::String(entry)))) => Some(entry.as_str()),
            _ => None,
        };
        // A head of every entry reads them by the collection as it is.
        let Some(entry) = entry else {
            return Ok(self.clone());
        };
        let Some(origin) = self.origin() else {
            let turned = self.reading_cell(the, &Term::var("this"), entry, key)?;
            return Ok(turned.map_or_else(
                || self.clone(),
                |turned| turned.turned_from(self.judged_as()),
            ));
        };
        let Some(source) = origin.rule.reading_cell(the, &origin.entity, entry, key)? else {
            return Ok(self.clone());
        };
        let head = source
            .heads()?
            .into_iter()
            .find_map(|head| match head.rule.origin() {
                Some(it) if it.at == origin.at => {
                    let of = Origin {
                        unturned: Some(origin.rule.clone()),
                        ..it.clone()
                    };
                    Some(head.rule.with_origin(of))
                }
                _ => None,
            });
        Ok(head.map_or_else(|| self.clone(), |head| head.turned_from(self.judged_as())))
    }

    /// This rule reading the one value `of` has in the entry `entry` of a
    /// keyed collection as `the`, the relation under its name or the
    /// collection, wherever it reads it as the other. A read at the key
    /// `key`, a variable, is of that entry too, and binds it. `None` where
    /// it has no such read. A read of every value, or of another entity's,
    /// stays as it is: it only passes values on, and by the other name it
    /// reads what they settle at.
    fn reading_cell(
        &self,
        the: &The,
        of: &Term<Any>,
        entry: &str,
        key: Option<&Term<Any>>,
    ) -> Result<Option<Self>, TypeError> {
        let is_other = |other: &The| match (the, other) {
            (The::Relation(relation), collection @ The::Collection { .. })
            | (collection @ The::Collection { .. }, The::Relation(relation)) => collection
                .entry(entry)
                .is_ok_and(|at| at.as_str() == relation.as_str()),
            _ => false,
        };
        let concepts = self.reading_derived(&is_other)?;
        let rule = concepts.as_ref().unwrap_or(self);
        let (mut turned, mut binds) = (false, false);
        let mut turn = |query: &ConceptQuery| -> Option<ConceptQuery> {
            let (name, field) = query.predicate.attribute_field()?;
            let same = match (query.terms.get("this")?, of) {
                (Term::Constant(read), Term::Constant(of)) => read == of,
                (read, of) => read.name().is_some() && read.name() == of.name(),
            };
            if !same || field.cardinality() != Cardinality::One || !is_other(field.the()) {
                return None;
            }
            let value = ConceptDescriptor::VALUE.to_string();
            let mut terms = Parameters::new();
            for (from, to) in [("this", "this"), (name, value.as_str())] {
                if let Some(term) = query.terms.get(from) {
                    terms.insert(to.to_string(), term.clone());
                }
            }
            if matches!(the, The::Relation(_)) {
                match (query.terms.get(&The::key_operand(name))?, key) {
                    (Term::Constant(Value::String(at)), _) if at == entry => {}
                    (read, Some(key)) if read.name().is_some() && read.name() == key.name() => {
                        binds = true;
                    }
                    _ => return None,
                }
            } else {
                let at = Term::Constant(Value::String(entry.to_string()));
                terms.insert(The::key_operand(&value), at);
            }
            turned = true;
            let read =
                ConceptFieldDescriptor::required(field.descriptor().clone().named(the.clone()));
            Some(ConceptQuery {
                terms,
                predicate: ConceptDescriptor::of_attribute(&read),
            })
        };
        let mut premises: Vec<Premise> = Vec::new();
        for premise in rule.analysis().premises() {
            let read = match premise {
                Premise::Assert(Proposition::Concept(query)) => {
                    turn(query).map(|query| Premise::Assert(Proposition::Concept(query)))
                }
                Premise::Unless(Negation(Proposition::Concept(query))) => {
                    turn(query).map(|query| Premise::Unless(Negation(Proposition::Concept(query))))
                }
                _ => None,
            };
            premises.push(read.unwrap_or_else(|| premise.clone()));
        }
        if !turned {
            return Ok(None);
        }
        if let Some(key) = key.filter(|_| binds) {
            premises.push(Premise::Assert(Proposition::Constraint(
                Constraint::Equality(Equality::new(
                    key.clone(),
                    Term::Constant(Value::String(entry.to_string())),
                )),
            )));
        }
        rule.with_body(premises).map(Some)
    }

    /// Whether every head of this rule is its own body with variables
    /// renamed, concluding a part of what the rule does. What the rule
    /// compiled by then holds of each head, so [`heads`](Self::heads) makes
    /// them. It is so where every write is of variables, each operand one of
    /// its own, and none may be missing: a constant, an operand written
    /// twice, an optional value and a fold each add to the head's body what
    /// the rule was never asked. A body that reads what may be missing is
    /// asked too: a head requires fewer variables than the rule does, and
    /// what is required decides there what is present.
    pub(super) fn splits_by_renaming(&self) -> bool {
        self.is_attribute_headed()
            || self.reduce().is_empty()
                && self.writes().is_some_and(|writes| {
                    writes
                        .assert
                        .iter()
                        .all(|write| !write.optional && write.has_operands_of_its_own())
                })
                && !self.analysis().premises().any(may_leave_missing)
    }

    /// This rule split into one rule per head attribute.
    ///
    /// A head field declared optional contributes a head only when the
    /// body binds it from a required source: the attribute relation
    /// holds values, never absences, and a rule whose body may leave
    /// the field absent derives nothing for it, nor does one that always
    /// leaves it absent. A reducing rule's
    /// reduced field keeps its fold, grouped by the entity alone; its
    /// other fields are derived from the unfolded body, which is what
    /// the fold's grouping already made them.
    pub fn heads(&self) -> Result<Vec<Head>, TypeError> {
        if self.is_attribute_headed() {
            let (_, field) = self
                .conclusion()
                .attribute_field()
                .expect("attribute-headed rules have an attribute field");
            return Ok(vec![Head {
                field: field.clone(),
                rule: self.clone(),
            }]);
        }

        let premises: Vec<_> = self.analysis().premises().cloned().collect();
        let taken = variables(&premises);
        if self.reduce().is_empty() {
            // A rule the engine writes for itself keeps no writes: they are
            // its concept's fields.
            let concept;
            let writes = match self.writes() {
                Some(writes) => writes,
                None => {
                    concept = Writes::of_concept(self.conclusion(), Polarity::Assert);
                    &concept
                }
            };
            return writes
                .assert
                .iter()
                .enumerate()
                .filter_map(|(at, write)| self.head_of(at, write, &premises, &taken).transpose())
                .collect();
        }
        let mut heads = Vec::new();

        for (name, field) in self.conclusion().with().iter() {
            let folded = self.reduce().iter().any(|entry| entry.field == name);
            if field.is_optional() && !folded && self.leaves_absent(name, &taken) {
                continue;
            }
            let mut map = Rename::new();
            // The body variable named after the head field becomes the
            // attribute concept's value operand; a body variable that
            // already uses that name, and is not the field, moves aside.
            let value = ConceptDescriptor::VALUE.to_string();
            if name != value {
                if taken.contains(&value) {
                    map.insert(value.clone(), fresh_name(&value, &taken, &map));
                }
                map.insert(name.to_string(), value.clone());
            }
            if let The::Collection { .. } = field.the() {
                let key = The::key_operand(name);
                let target = The::key_operand(&value);
                if key != target {
                    if taken.contains(&target) {
                        map.insert(target.clone(), fresh_name(&target, &taken, &map));
                    }
                    map.insert(key, target);
                }
            }

            // The head derives into the relation, whatever domain the
            // field it came from lists over it.
            // A variable layer it writes into is a variable of the body,
            // renamed as the body is: `x in ?x` writes into the layer its
            // value names, and the value is now `is`.
            let relation = ConceptFieldDescriptor::required(field.descriptor().clone().plain());
            let relation = match field
                .descriptor()
                .layer()
                .and_then(Term::name)
                .and_then(|layer| map.get(layer))
            {
                Some(renamed) => relation.in_layer(Term::var(renamed)),
                None => relation,
            };
            let conclusion = ConceptDescriptor::of_attribute(&relation);
            let mut body = rename_premises(&premises, &map)?;
            // An optional head field derives a value only where the
            // body bound one: the relation holds values, never
            // absences, so the value is narrowed to its present
            // shapes, which also drops the rows that lack it.
            if field.is_optional() && !folded {
                let present = field
                    .content_type()
                    .map(Kind::from)
                    .unwrap_or_else(|| Kind::from(Primitive::ALL))
                    .required();
                body.push(Premise::Assert(Proposition::Constraint(
                    Constraint::TypeOf(TypeOf::new(Term::<Any>::var(&value), present)),
                )));
            }
            let reduce: BTreeMap<String, ReduceSpec> = self
                .reduce()
                .iter()
                .filter(|entry| entry.field == name)
                .map(|entry| {
                    let renamed = |term: &Term<Any>| rename_term(term, &map);
                    let mut spec = ReduceSpec::from(entry);
                    // A rule folds over what all of its folds name, and so
                    // does the head of one of them.
                    if entry.weighs() {
                        let read = |of: &ReduceEntry| {
                            let read = iter::once(&of.input).chain(&of.by).chain(&of.with);
                            read.cloned().collect::<Vec<_>>()
                        };
                        let own = read(entry);
                        let others = self.reduce().iter().flat_map(read);
                        spec.with.extend(others.filter(|term| !own.contains(term)));
                    }
                    spec.of = renamed(&spec.of);
                    spec.by = spec.by.as_ref().map(renamed);
                    spec.with = spec.with.iter().map(renamed).collect();
                    let mut seen = Vec::new();
                    spec.with.retain(|term| {
                        let new = !seen.contains(term);
                        seen.push(term.clone());
                        new
                    });
                    (value.clone(), spec)
                })
                .collect();

            let rule = if reduce.is_empty() {
                compile_internal::<DeductiveRule>(conclusion, body)
            } else {
                compile_selective::<DeductiveRule>(conclusion, body, reduce.into_iter().collect())
            };
            match rule {
                Ok(rule) => {
                    // A plain head shares its source's body through the
                    // memo; a reducing head folds its own.
                    heads.push(Head {
                        field: field.clone(),
                        rule,
                    })
                }
                Err(TypeError::RequiredHeadFromOptional { .. }) if field.is_optional() => {}
                Err(error) => return Err(error),
            }
        }

        Ok(heads)
    }

    /// Whether the body, which names the variables `taken`, leaves the
    /// variable `name` absent in every row: it does not name it, or its reads may each be missing and
    /// have no type in common, so they meet only where all are. A field of it
    /// has no value to derive, and asking for one is a contradiction a reader
    /// of the relation must not meet.
    fn leaves_absent(&self, name: &str, taken: &BTreeSet<String>) -> bool {
        if !taken.contains(name) {
            return true;
        }
        self.analysis().type_of(name).is_some_and(|kind| {
            let kinds = kind.primitive_part();
            kinds.contains_nothing() && kinds.required().is_empty()
        })
    }

    /// The head concluding the write at `at` of this rule's writes: the
    /// rule concluding the write's attribute concept from this rule's
    /// body, its entity renamed `this`, its value `is` and its key
    /// `is/key`. A term the body does not bind under a name of its own (a
    /// constant, or a variable another operand already takes) is equated
    /// with the operand instead. The head shares this rule's body through
    /// the memo ([`Origin`]). `None` for an optional write the body may
    /// leave absent, which derives nothing.
    fn head_of(
        &self,
        at: usize,
        write: &Write,
        premises: &[Premise],
        taken: &BTreeSet<String>,
    ) -> Result<Option<Head>, TypeError> {
        if write.optional
            && let Some(name) = write.value().name()
            && self.leaves_absent(name, taken)
        {
            return Ok(None);
        }
        let value = ConceptDescriptor::VALUE.to_string();
        let mut operands: Vec<(String, &Term<Any>)> = vec![
            ("this".to_string(), &write.of),
            (value.clone(), write.value()),
        ];
        if let Some(key) = &write.key {
            operands.push((The::key_operand(&value), key));
        }
        let mut map = Rename::new();
        // The variables standing for an operand, renamed or already so
        // named.
        let mut claimed: BTreeSet<&str> = BTreeSet::new();
        let mut equated: Vec<(String, Term<Any>)> = Vec::new();
        for (operand, term) in &operands {
            match term.name() {
                Some(name) if claimed.insert(name) => {
                    if name != operand {
                        map.insert(name.to_string(), operand.clone());
                    }
                }
                _ => equated.push((operand.clone(), (*term).clone())),
            }
        }
        // A body variable named like an operand it does not stand for
        // moves aside.
        for (operand, _) in &operands {
            if taken.contains(operand) && !claimed.contains(operand.as_str()) {
                let fresh = fresh_name(operand, taken, &map);
                map.insert(operand.clone(), fresh);
            }
        }
        let mut body = rename_premises(premises, &map)?;
        for (operand, term) in equated {
            let term = rename_term(&term, &map);
            body.push(Premise::Assert(Proposition::Constraint(
                Constraint::Equality(Equality::new(Term::<Any>::var(&operand), term)),
            )));
        }
        // An optional write derives a value only where the body bound
        // one: the relation holds values, never absences.
        if write.optional {
            let present = write
                .attribute
                .content_type()
                .map(Kind::from)
                .unwrap_or_else(|| Kind::from(Primitive::ALL))
                .required();
            body.push(Premise::Assert(Proposition::Constraint(
                Constraint::TypeOf(TypeOf::new(Term::<Any>::var(&value), present)),
            )));
        }
        // The head derives into the relation, whatever domain the write
        // lists over it. A variable layer it writes into is a variable of
        // the body, renamed as the body is: `hint in ?hint` writes into
        // the layer its value names, and the value is now `is`.
        let relation = ConceptFieldDescriptor::required(write.attribute.clone().plain());
        let relation = match write
            .layer()
            .and_then(Term::name)
            .and_then(|layer| map.get(layer))
        {
            Some(renamed) => relation.in_layer(Term::var(renamed)),
            None => relation,
        };
        let conclusion = ConceptDescriptor::of_attribute(&relation);
        match compile_internal::<DeductiveRule>(conclusion, body) {
            Ok(rule) => Ok(Some(Head {
                field: write.field(),
                rule: rule.with_origin(Origin {
                    rule: self.clone(),
                    at,
                    entity: write.of.clone(),
                    value: write.value().clone(),
                    key: write.key.clone(),
                    pinned: None,
                    unturned: None,
                }),
            })),
            Err(TypeError::RequiredHeadFromOptional { .. }) if write.optional => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::{AttributeDescriptor, Type};
    use crate::concept::query::ConceptQuery;
    use crate::parameters::Parameters;
    use crate::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
    use crate::the;

    fn attribute(the: &str, cardinality: Cardinality) -> AttributeDescriptor {
        AttributeDescriptor::new(the.parse().unwrap(), the, cardinality, Some(Type::String))
    }

    fn concept(fields: &[(&str, &str)]) -> ConceptDescriptor {
        ConceptDescriptor::try_from(
            fields
                .iter()
                .map(|(name, the)| (*name, attribute(the, Cardinality::One)))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    fn premise(predicate: ConceptDescriptor, terms: &[(&str, &str)]) -> Premise {
        let mut parameters = Parameters::new();
        for (slot, variable) in terms {
            parameters.insert(slot.to_string(), Term::<Any>::var(*variable));
        }
        Premise::Assert(Proposition::Concept(ConceptQuery {
            terms: parameters,
            predicate,
        }))
    }

    #[dialog_common::test]
    fn it_splits_a_concept_head_per_attribute() -> anyhow::Result<()> {
        let employee = concept(&[("name", "person/name"), ("role", "employee/role")]);
        let contractor = concept(&[("name", "person/name"), ("position", "contract/position")]);
        let rule = DeductiveRule::new(
            employee,
            vec![premise(
                contractor,
                &[("this", "this"), ("name", "name"), ("position", "role")],
            )],
        )?;

        let heads = rule.heads()?;
        assert_eq!(heads.len(), 2);

        for head in &heads {
            assert!(head.rule.is_attribute_headed());
            assert_eq!(
                head.rule.conclusion().this(),
                ConceptDescriptor::of_attribute(&head.field).this()
            );
            let operands: Vec<String> = head.rule.conclusion().operands().collect();
            assert_eq!(operands, vec!["this".to_string(), "is".to_string()]);
        }
        let names: Vec<_> = heads
            .iter()
            .map(|head| head.field.the().to_string())
            .collect();
        assert_eq!(names, vec!["person/name", "employee/role"]);
        Ok(())
    }

    /// `?v`, read as a natural and as a boolean where either may be missing,
    /// is there in no row: the rule has a head for its text and none for it.
    #[dialog_common::test]
    fn it_has_no_head_for_a_field_always_absent() -> anyhow::Result<()> {
        for (count, done) in [
            ("natural:", "boolean:"),
            ("natural:8", "boolean:"),
            ("boolean:", "integer:16"),
            ("text:", "float:32"),
        ] {
            let rule: DeductiveRule = serde_json::from_value(serde_json::json!({
                "deduce": { "with": {
                    "text": { "the": "out/text", "as": "text:" },
                    "v": { "the": "out/v", "as": "text:", "optional": true }
                } },
                "when": [reading("doc/count", count), reading("doc/done", done)]
            }))?;
            let heads = rule.heads()?;
            let concluded: Vec<_> = heads
                .iter()
                .map(|head| head.field.the().to_string())
                .collect();
            assert_eq!(concluded, vec!["out/text"], "{count} {done}");
        }
        Ok(())
    }

    /// A premise reading `doc/title` into `?text`, and `the` as `kind` into
    /// `?v` where it is there.
    fn reading(the: &str, kind: &str) -> serde_json::Value {
        serde_json::json!({
            "assert": { "with": {
                "title": { "the": "doc/title", "as": "text:" },
                "v": { "the": the, "as": kind, "optional": true }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } },
                "v": { "?": { "name": "v" } }
            }
        })
    }

    /// A field that may be missing, and that no premise names, is there in no
    /// row either: the rule compiles, and has no head for it. One that only an
    /// `unless` names is refused, as every variable of it nothing binds is.
    #[dialog_common::test]
    fn it_has_no_head_for_an_optional_field_no_premise_names() -> anyhow::Result<()> {
        let concluding = |unless: Vec<serde_json::Value>| {
            serde_json::from_value::<DeductiveRuleDescriptor>(serde_json::json!({
                "deduce": { "with": {
                    "text": { "the": "out/text", "as": "text:" },
                    "w": { "the": "out/v", "as": "text:", "optional": true }
                } },
                "when": [reading("doc/note", "text:")],
                "unless": unless
            }))
        };
        let rule = concluding(Vec::new())?.compile()?;
        let concluded: Vec<_> = rule
            .heads()?
            .iter()
            .map(|head| head.field.the().to_string())
            .collect();
        assert_eq!(concluded, vec!["out/text"]);

        let mut done = reading("doc/done", "text:");
        done["where"]["v"] = serde_json::json!({ "?": { "name": "w" } });
        let refused = concluding(vec![done])?.compile();
        assert!(
            matches!(&refused, Err(TypeError::RequiredBindings { required }) if required.contains("w")),
            "{refused:?}"
        );
        Ok(())
    }

    /// Which rules are compiled without making their heads, each of which
    /// has them all, and which are asked for them: those whose head writes a
    /// constant, one variable in two places or a value that may be missing.
    /// A constant its relation does not hold is what the asking refuses.
    #[dialog_common::test]
    fn it_makes_the_heads_only_where_one_can_fail() -> anyhow::Result<()> {
        use serde_json::{Value as Json, from_value, json};
        let var = |name: &str| json!({ "?": { "name": name } });
        let write = |the: Json, of: Json, is: Json| json!({ "attribute": { "the": the, "cardinality": "one" }, "of": of, "is": is });
        let compile = |deduce: Vec<Json>| {
            let read = |the: &str, of: &str, is: &str| json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" }, "where": { "of": var(of), "is": var(is) } });
            from_value::<DeduceDescriptor>(json!({
                "deduce": deduce,
                "when": [read("doc/a", "e", "v"), read("doc/b", "e", "w"), read("doc/c", "x", "k")]
            }))
            .map(|rule| rule.compile())
        };
        let (a, b) = (json!("out/a"), json!("out/b"));
        let entries = json!({ "domain": "out.d", "keyed": "dictionary" });
        let mut keyed = write(entries, var("e"), var("w"));
        keyed["key"] = var("k");
        let mut keyed_by_value = keyed.clone();
        keyed_by_value["key"] = var("w");
        let mut missing = write(b.clone(), var("e"), var("w"));
        missing["optional"] = json!(true);
        let first = write(a, var("e"), var("v"));
        for (second, renamed) in [
            (write(b.clone(), var("e"), var("w")), true),
            (write(b.clone(), var("x"), var("w")), true),
            (write(b.clone(), var("e"), var("v")), true),
            (keyed, true),
            (keyed_by_value, false),
            (write(b.clone(), var("e"), var("e")), false),
            (write(b.clone(), var("e"), json!(1)), false),
            (
                write(b.clone(), json!({ "entity:": "doc:1" }), var("w")),
                false,
            ),
            (missing, false),
        ] {
            let rule = compile(vec![first.clone(), second.clone()])??;
            assert_eq!(rule.splits_by_renaming(), renamed, "{second}");
            assert_eq!(rule.heads()?.len(), 2, "{second}");
        }

        let mut unheld = write(b, var("e"), json!(-4));
        unheld["attribute"]["as"] = json!("natural:");
        let refused = compile(vec![first, unheld])?;
        assert!(
            matches!(refused, Err(TypeError::TypeInference { .. })),
            "{refused:?}"
        );
        Ok(())
    }

    /// A variable a head requires is present through an `==`, whether it is
    /// written as a value, as an entity or as a key: a rule of two writes
    /// compiles where the rule of each does, and has both heads. With no `==`
    /// the variable may be missing, and each is refused.
    #[dialog_common::test]
    fn it_requires_an_entity_and_a_key_as_it_does_a_value() -> anyhow::Result<()> {
        use serde_json::{Value as Json, from_value, json};
        let var = |name: &str| json!({ "?": { "name": name } });
        let write = |the: &str, of: &str, is: &str| {
            json!({
                "attribute": { "the": the, "cardinality": "many" }, "of": var(of), "is": var(is)
            })
        };
        let entry = json!({
            "attribute": {
                "the": { "domain": "out.d", "keyed": "dictionary" }, "cardinality": "one"
            },
            "of": var("p"), "is": var("t"), "key": var("k")
        });
        let compile =
            |deduce: &[&Json], tied: Option<&str>| {
                let mut when = vec![
                    json!({
                        "assert": { "the": { "symbol:": "doc/title" }, "cardinality": "many" },
                        "where": { "of": var("p"), "is": var("t") }
                    }),
                    json!({
                        "assert": {
                            "the": { "symbol:": "doc/a0" }, "cardinality": "many", "optional": true
                        },
                        "where": { "of": var("p"), "is": var("k") }
                    }),
                ];
                when.extend(tied.map(
                    |to| json!({ "assert": "==", "where": { "this": var("k"), "is": var(to) } }),
                ));
                from_value::<DeduceDescriptor>(json!({ "deduce": deduce, "when": when }))
                    .map(|rule| rule.compile())
            };
        let title = write("out/f0", "p", "t");
        let (value, entity) = (write("out/f0", "p", "k"), write("out/f1", "k", "p"));
        for deduce in [
            vec![&title, &value],
            vec![&title, &entity],
            vec![&value, &entity],
            vec![&title, &entry],
            vec![&value],
            vec![&entity],
            vec![&entry],
        ] {
            for tied in ["k", "m"] {
                let rule = compile(&deduce, Some(tied))??;
                assert_eq!(rule.heads()?.len(), deduce.len(), "{deduce:?} {tied}");
            }
            let refused = compile(&deduce, None)?;
            assert!(
                matches!(refused, Err(TypeError::RequiredHeadFromOptional { .. })),
                "{deduce:?}: {refused:?}"
            );
        }
        // Its heads are asked for, though each write is of its own variables.
        assert!(!compile(&[&title, &entity], Some("k"))??.splits_by_renaming());
        Ok(())
    }

    /// A rule that compiles is rebuilt where another derives a relation it
    /// reads, with the types it was accepted with: read where
    /// it may be missing, a variable meets another read of it in one number
    /// type alone, so an integer and a natural leave it missing in every row.
    #[dialog_common::test]
    fn it_rebuilds_a_rule_with_the_types_it_was_accepted_with() -> anyhow::Result<()> {
        use serde_json::{from_value, json};
        let var = |name: &str| json!({ "?": { "name": name } });
        let titled = |the: &str, kind: &str| {
            json!({
                "assert": { "with": {
                    "title": { "the": "doc/title", "as": "text:" },
                    "v": { "the": the, "as": kind, "optional": true }
                } },
                "where": { "this": var("this"), "title": var("text"), "v": var("v") }
            })
        };
        let rule: DeductiveRule = from_value(json!({
            "deduce": { "with": {
                "text": { "the": "out/text", "as": "text:" },
                "v": { "the": "out/v", "as": "text:", "optional": true }
            } },
            "when": [
                {
                    "assert": {
                        "the": { "symbol:": "doc.list/x" },
                        "optional": true,
                        "cardinality": "many"
                    },
                    "where": { "of": var("this"), "is": var("v") }
                },
                titled("doc/count", "integer:"),
                titled("doc/size", "natural:")
            ]
        }))?;
        let relation = |the: &The| matches!(the, The::Relation(_));
        let collection = |the: &The| !matches!(the, The::Relation(_));
        let read = rule.reading_derived(&relation)?.expect("it reads one");
        // None for the field that is missing in every row, as before.
        assert_eq!(read.heads()?.len(), rule.heads()?.len());
        for head in rule.heads()? {
            assert!(head.rule.reading_derived(&relation)?.is_some());
        }
        // An entry it names is a relation, whatever collection holds it.
        assert!(rule.reading_derived(&collection)?.is_none());
        Ok(())
    }

    #[dialog_common::test]
    fn it_returns_an_attribute_headed_rule_as_its_own_head() -> anyhow::Result<()> {
        let named = concept(&[("name", "person/name")]);
        let field = named.with().iter().next().unwrap().1.clone();
        let target = ConceptDescriptor::of_attribute(&field);
        let rule = DeductiveRule::new(
            target.clone(),
            vec![premise(named, &[("this", "this"), ("name", "is")])],
        )?;

        let heads = rule.heads()?;
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0].rule, rule);
        Ok(())
    }

    #[dialog_common::test]
    fn it_moves_a_body_variable_named_is_aside() -> anyhow::Result<()> {
        // A source head with a field named `is` beside the one being
        // split: in the `label` head that field is a body variable
        // named `is`, which the head's own value operand would capture.
        let labelled = concept(&[("label", "thing/label"), ("is", "thing/is")]);
        let named = concept(&[("name", "person/name"), ("is", "person/is")]);
        let rule = DeductiveRule::new(
            labelled,
            vec![premise(
                named,
                &[("this", "this"), ("name", "label"), ("is", "is")],
            )],
        )?;

        let heads = rule.heads()?;
        assert_eq!(heads.len(), 2);
        let label = heads
            .iter()
            .find(|head| head.field.the().to_string().contains("thing/label"))
            .expect("the label head");
        let body: Vec<_> = label.rule.analysis().premises().collect();
        let Premise::Assert(Proposition::Concept(query)) = body[0] else {
            panic!("expected the concept premise");
        };
        assert_eq!(query.terms.get("name").unwrap().name(), Some("is"));
        // The split head reads the `is` field nowhere else, so the body
        // variable is used once and spelled as a blank: either way it
        // is not the head's `is`.
        let aside = query.terms.get("is").unwrap().name();
        assert_ne!(aside, Some("is"), "the body variable moved out of the way");
        Ok(())
    }

    #[dialog_common::test]
    fn it_identifies_a_single_attribute_concept_with_its_attribute() {
        let named = concept(&[("name", "person/name")]);
        let field = named.with().iter().next().unwrap().1.clone();
        assert_eq!(
            named.this(),
            ConceptDescriptor::of_attribute(&field).this(),
            "field names do not take part in a concept's identity"
        );
        assert!(named.attribute_field().is_some());
        let employee = concept(&[("name", "person/name"), ("role", "employee/role")]);
        assert!(employee.attribute_field().is_none());
        let _ = the!("person/name");
    }
}
