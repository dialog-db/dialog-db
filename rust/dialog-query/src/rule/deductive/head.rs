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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::iter;
use std::sync::Arc;

use super::rename::{Rename, fresh_name, rename_premises, rename_term, variables};
use crate::attribute::The;
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::{Constraint, Equality, TypeOf};
use crate::corpus::Value;
use crate::error::TypeError;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::reduce::{ReduceEntry, ReduceSpec};
use crate::rule::Compile;
use crate::rule::analyzer::Authored;
use crate::rule::canonical::{canonicalize, canonicalize_writes};
use crate::rule::deductive::{DeductiveRule, Origin};
use crate::rule::write::{Polarity, Write, Writes};
use crate::rule::{compile_defined_head, compile_internal, compile_selective};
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

/// Whether every row `query` yields plainly binds each of its terms to a
/// value: no field may be missing, and no term is a pattern or says a type of
/// its own that lists or could admit `Nothing`. `false` says only that the
/// query's schema has to be asked.
fn always_present(query: &ConceptQuery) -> bool {
    let plain = |term: &Term<Any>| {
        term.kind()
            .is_none_or(|kind| !kind.is_optional() && !kind.lists())
    };
    !query.terms.has_shapes()
        && query.terms.iter().all(|(_, term)| plain(term))
        && query.predicate.with().iter().all(|(_, field)| {
            !field.is_optional()
                && field
                    .content_type()
                    .is_none_or(|ty| !Kind::from(ty).is_optional())
        })
}

/// Whether `premise` binds a variable to a value that may be missing: an
/// attribute or a field read where it may be, or a member of a record.
fn may_leave_missing(premise: &Premise) -> bool {
    let Premise::Assert(proposition) = premise else {
        return false;
    };
    // Most premises are concepts that say so themselves, and a schema is
    // built anew each time it is asked for.
    if let Proposition::Concept(query) = proposition
        && always_present(query)
    {
        return false;
    }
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

    /// Whether every head of this rule is its own body with variables
    /// renamed, concluding a part of what the rule does. What the rule
    /// compiled by then holds of each head, so [`heads`](Self::heads) makes
    /// them. It is so where every write is of variables, each operand one of
    /// its own, and none may be missing: a constant, an operand written
    /// twice, an optional value and a fold beside other writes each add to
    /// the head's body what the rule was never asked. A body that reads what
    /// may be missing is asked too, where the rule writes more than once: a
    /// head requires fewer variables than the rule does, and what is required
    /// decides there what is present. The head of a rule's one write requires
    /// what the rule does, and folds what it folds. Asked too is one that
    /// writes a number into fields of several types, which the rule reads as
    /// none does.
    pub(super) fn splits_by_renaming(&self) -> bool {
        if self.is_attribute_headed() {
            return true;
        }
        if self.analysis().several.is_some() {
            return false;
        }
        match self.writes().map(|writes| writes.assert.as_slice()) {
            None => false,
            Some([write]) => !write.optional && write.has_operands_of_its_own(),
            Some(writes) => {
                self.reduce().is_empty()
                    && writes
                        .iter()
                        .all(|write| !write.optional && write.has_operands_of_its_own())
                    && !self.analysis().premises().any(may_leave_missing)
            }
        }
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

            let renamed = self.renamed_onto(&conclusion, &body, &map)?;
            let rule = if let Some(rule) = renamed {
                Ok(rule)
            } else if reduce.is_empty() {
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

    /// `key`, the key a head or a read names an entry by, and all that premises
    /// of this rule equate it with: 0.5 stored a head's key as a variable of
    /// its own, beside `?key == "a"` where it was a text (`{"a" ?t}`) and
    /// `?key == ?k` where the body binds it (`{?k ?t}`).
    pub(crate) fn equated<'a>(&'a self, key: &'a Term<Any>) -> Vec<&'a Term<Any>> {
        let mut found = vec![key];
        if key.name().is_none() {
            return found;
        }
        let mut beside: HashMap<&str, Vec<&Term<Any>>> = HashMap::new();
        for premise in self.analysis().premises() {
            let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) = premise
            else {
                continue;
            };
            let (Pattern::Term(this), Pattern::Term(is)) = (&equality.this, &equality.is) else {
                continue;
            };
            for (one, other) in [(this, is), (is, this)] {
                if let Some(name) = one.name() {
                    beside.entry(name).or_default().push(other);
                }
            }
        }
        let mut at = 0;
        while let Some(name) = found.get(at).map(|term| term.name()) {
            at += 1;
            // Taken out, so each variable is followed once.
            let others = name.and_then(|name| beside.remove(name));
            found.extend(others.into_iter().flatten());
        }
        found
    }

    /// The text `key` is by a premise of this rule, and `key` itself where
    /// none says one.
    fn text_of<'a>(&'a self, key: &'a Term<Any>) -> &'a Term<Any> {
        let text = |term: &&Term<Any>| matches!(term, Term::Constant(Value::String(_)));
        self.equated(key).into_iter().find(text).unwrap_or(key)
    }

    /// The key this rule, a head of one, concludes its collection's entry at:
    /// a text, or a variable where it may be any. `None` for a head of no
    /// keyed collection.
    pub(crate) fn concluded_key(&self) -> Option<Term<Any>> {
        if let Some(origin) = self.origin() {
            return origin.key.clone();
        }
        let (_, field) = self.conclusion().attribute_field()?;
        matches!(field.the(), The::Collection { .. }).then(|| {
            let key = Term::var(The::key_operand(ConceptDescriptor::VALUE));
            self.text_of(&key).clone()
        })
    }

    /// The rule concluding `conclusion`, the concept of the one attribute this
    /// rule concludes, from `body`, where that is this rule with its variables
    /// renamed as `map` says: made of this rule's analysis, renamed so too,
    /// and not by compiling the body again. `None` where a head is more than
    /// that: this rule concludes several attributes, or one that may be
    /// missing or is one of a list of values, each of which its body is typed
    /// by; or the head's canonical spelling is of other premises.
    fn renamed_onto(
        &self,
        conclusion: &ConceptDescriptor,
        body: &[Premise],
        map: &Rename,
    ) -> Result<Option<Self>, TypeError> {
        let analysis = self.analysis();
        let mut fields = self.conclusion().with().iter();
        let (Some((_, field)), None) = (fields.next(), fields.next()) else {
            return Ok(None);
        };
        if !self.splits_by_renaming()
            || analysis.unheld.is_some()
            || field.is_optional()
            || !field.descriptor().among().is_empty()
        {
            return Ok(None);
        }
        let reduce = analysis.folds_as(map);
        // Its locals go by the names its definition gives them.
        if reduce.is_empty() && self.is_as_defined() {
            let head = analysis.respelled(conclusion.clone(), body.to_vec(), map);
            let writes = Writes::of_concept(conclusion, Polarity::Assert);
            return Ok(Some(
                DeductiveRule::from_analysis(head).spelled_later(writes),
            ));
        }
        let canonical = if reduce.is_empty() {
            let writes = Writes::of_concept(conclusion, Polarity::Assert);
            canonicalize_writes(&writes, body)?
        } else {
            let folds: Vec<_> = reduce
                .iter()
                .map(|entry| (entry.field.clone(), ReduceSpec::from(entry)))
                .collect();
            canonicalize(conclusion, body, &folds)?
        };
        let Some(renames) = canonical.renames else {
            return Ok(None);
        };
        let respelled = canonical.premises != body;
        // Both renamings as one: a variable `map` moved is found under the
        // name it moved to, and any other under its own.
        let moved = map
            .iter()
            .map(|(from, to)| (from.clone(), renames.get(to).unwrap_or(to).clone()));
        let kept = renames
            .iter()
            .filter(|(from, _)| !map.contains_key(*from))
            .map(|(from, to)| (from.clone(), to.clone()));
        let names: Rename = kept.chain(moved).collect();
        let mut head = analysis.respelled(conclusion.clone(), canonical.premises, &names);
        if respelled {
            head.authored = Some(Arc::new(Authored {
                premises: body.to_vec(),
                reduce,
                writes: None,
            }));
        }
        head.canonical = Some(Arc::new(canonical.spelled));
        Ok(Some(DeductiveRule::from_analysis(head)))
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
        // Its only write, and no premise beside the body's: the head is this
        // rule with its variables renamed, and is reported under its name.
        let whole = !write.optional
            && equated.is_empty()
            && self.writes().is_none_or(|writes| writes.len() == 1)
            && self.conclusion().with().iter().count() == 1;
        let named = self.analysis.definition.as_ref().filter(|_| whole);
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
        let compiled = match self.renamed_onto(&conclusion, &body, &map)? {
            Some(rule) => Ok(rule),
            None if self.is_as_defined() => compile_defined_head(conclusion, body),
            None => compile_internal::<DeductiveRule>(conclusion, body),
        };
        match compiled {
            Ok(rule) => Ok(Some(Head {
                field: write.field(),
                rule: match named {
                    Some(definition) => rule.defined_as(definition.clone()),
                    None => rule,
                }
                .with_origin(Origin {
                    rule: self.clone(),
                    at,
                    entity: write.of.clone(),
                    value: write.value().clone(),
                    key: write.key.as_ref().map(|key| self.text_of(key).clone()),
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
    use crate::attribute::{AttributeDescriptor, Cardinality, Type};
    use crate::concept::query::ConceptQuery;
    use crate::parameters::Parameters;
    use crate::rule::{DeduceDescriptor, DeductiveRuleDescriptor, TypeEnv};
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

    /// The key a head concludes at is the text it names, whether the head says
    /// it or, as 0.5 stored it, a premise beside a variable key does. A key a
    /// premise binds to anything else is the variable it is.
    #[dialog_common::test]
    fn it_concludes_at_the_key_a_premise_equates_with_a_text() -> anyhow::Result<()> {
        let list = serde_json::json!({ "domain": "app.list", "keyed": "dictionary" });
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let from = serde_json::json!({
            "assert": { "with": { "title": { "the": "app/title", "as": "text:" } } },
            "where": { "this": var("this"), "title": var("title") }
        });
        let equal = |this: &str, is: serde_json::Value| serde_json::json!({ "assert": "==", "where": { "this": var(this), "is": is } });
        let key = |premises: Vec<serde_json::Value>| -> anyhow::Result<Term<Any>> {
            let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
                "deduce": { "with": { "title": { "the": list, "as": "text:" } } },
                "when": premises
            }))?;
            let heads = rule.compile()?.heads()?;
            let origin = heads[0].rule.origin().expect("split from the rule");
            Ok(origin.key.clone().expect("a key"))
        };
        let text = Term::Constant(Value::String("a".into()));
        let named = equal("title/key", serde_json::json!("a"));
        assert_eq!(key(vec![from.clone(), named])?, text);
        let bound = key(vec![from.clone(), equal("title/key", var("title"))])?;
        assert!(bound.name().is_some(), "{bound:?}");

        let today: DeduceDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": [{
                "attribute": { "the": list, "as": "text:" },
                "of": var("this"),
                "key": "a",
                "is": var("title")
            }],
            "when": [from]
        }))?;
        let heads = today.compile()?.heads()?;
        let origin = heads[0].rule.origin().expect("split from the rule");
        assert_eq!(origin.key, Some(text));
        Ok(())
    }

    /// Reading the stored body of a rule of one head, and making that head,
    /// analyzes one body: the spelling the rule runs by and the head are that
    /// body under other names. Each head is the rule that compiling its body
    /// makes, in its identity, its premises, their types and what they depend
    /// on.
    #[dialog_common::test]
    fn it_analyzes_one_body_to_read_a_rule_of_one_head() -> anyhow::Result<()> {
        use crate::rule::analyzer::analyses;
        use serde_json::{Value as Json, json};

        let var = |name: &str| json!({ "?": { "name": name } });
        let read = |the: &str, of: &str, is: &str| {
            json!({
                "assert": { "the": { "symbol:": the }, "cardinality": "one" },
                "where": { "of": var(of), "is": var(is) }
            })
        };
        let write = |is: Json| {
            json!({
                "attribute": { "the": "out/a", "cardinality": "one" }, "of": var("e"), "is": is
            })
        };
        let mut counted = write(var("v"));
        counted["fold"] = json!({ "apply": "count" });
        for (form, deduce) in [
            ("a variable", write(var("v"))),
            (
                "a tuple",
                write(json!({ "match": { "tuple": [var("v"), var("e")] } })),
            ),
            ("a fold", counted),
        ] {
            let written: DeduceDescriptor = serde_json::from_value(json!({
                "deduce": [deduce],
                "when": [read("doc/a", "e", "x"), read("doc/b", "x", "v")]
            }))?;
            let body = written.compile()?.encode();

            let before = analyses();
            let rule = DeductiveRule::read(&body)?;
            let head = rule.heads()?.remove(0).rule;
            assert_eq!(analyses() - before, 1, "{form}");

            let given = head.analysis().authored.as_ref();
            let (given, folds) = given.map_or(
                (&head.analysis().premises, &head.analysis().reduce),
                |given| (&given.premises, &given.reduce),
            );
            let folds = folds
                .iter()
                .map(|fold| (fold.field.clone(), ReduceSpec::from(fold)))
                .collect();
            let compiled = compile_selective::<DeductiveRule>(
                head.conclusion().clone(),
                given.clone(),
                folds,
            )?;
            let (made, compiled) = (head.analysis(), compiled.analysis());
            assert_eq!(
                head.earlier_identity(),
                DeductiveRule::from_analysis(compiled.clone()).earlier_identity()
            );
            let shown = |premises: &[Premise]| {
                let shown = premises.iter().map(|premise| premise.to_string());
                shown.collect::<Vec<_>>()
            };
            assert_eq!(shown(&made.premises), shown(&compiled.premises), "{form}");
            assert_eq!(made.graph, compiled.graph, "{form}");
            let kinds = |types: &TypeEnv| {
                let kinds = types.iter();
                let kinds = kinds.map(|(name, kind)| (name.clone(), kind.clone()));
                kinds.collect::<BTreeMap<_, _>>()
            };
            assert_eq!(kinds(&made.types), kinds(&compiled.types), "{form}");
        }
        Ok(())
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

    /// A premise that may leave a value missing is told from one that never
    /// does: by a field that may be, by a term that takes nothing, and not by
    /// a term that is no variable.
    #[dialog_common::test]
    fn it_tells_a_premise_that_may_leave_a_value_missing() -> anyhow::Result<()> {
        use serde_json::{Value as Json, json};
        let nothing =
            json!({ "?": { "name": "v", "type": { "type": { "text": {}, "option": {} } } } });
        let read = |field: Json, term: Json| -> anyhow::Result<Premise> {
            // A concept has one field at least that is never missing, and one
            // of a single field takes a term that takes nothing as a left join.
            let with = match field.get("optional") {
                Some(_) => json!({ "there": { "the": "doc/there", "as": "text:" }, "v": field }),
                None => json!({ "v": field }),
            };
            Ok(Premise::Assert(serde_json::from_value(json!({
                "assert": { "with": with },
                "where": { "this": { "?": { "name": "this" } }, "v": term }
            }))?))
        };
        let named = json!({ "?": { "name": "v" } });
        let there = json!({ "the": "doc/v", "as": "text:" });
        let untyped = json!({ "the": "doc/v" });
        let missing = json!({ "the": "doc/v", "as": "text:", "optional": true });
        for (field, term, may) in [
            (&there, &named, false),
            (&untyped, &named, false),
            (&there, &json!("a"), false),
            (&missing, &named, true),
            (&missing, &json!("a"), false),
            (&there, &nothing, true),
        ] {
            let premise = read(field.clone(), term.clone())?;
            assert_eq!(may_leave_missing(&premise), may, "{field} {term}");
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
    /// constant, one variable in two places or a value that may be missing,
    /// or, beside another write, a fold.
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

        // A rule of one write: a value it folds is of the head's own, whatever
        // is folded, and so is its entity, one the author names too: a rule
        // that folds binds it to a variable in its body.
        let folded = |of: Json, is: Json, fold: Json| {
            let mut write = write(b.clone(), of, is);
            write["fold"] = fold;
            write
        };
        let (count, listed) = (
            json!({ "apply": "count" }),
            json!({ "apply": "list", "by": var("w") }),
        );
        for (one, renamed) in [
            (first.clone(), true),
            (folded(var("e"), var("v"), count.clone()), true),
            (folded(var("e"), var("e"), count.clone()), true),
            (folded(var("e"), var("v"), listed), true),
            (folded(json!({ "entity:": "doc:1" }), var("v"), count), true),
            (write(b.clone(), var("e"), var("e")), false),
            (write(b.clone(), var("e"), json!(1)), false),
        ] {
            let rule = compile(vec![one.clone()])??;
            assert_eq!(rule.splits_by_renaming(), renamed, "{one}");
            assert_eq!(rule.heads()?.len(), 1, "{one}");
        }

        let mut unheld = write(b, var("e"), json!(-4));
        unheld["attribute"]["as"] = json!("natural:");
        for deduce in [vec![first, unheld.clone()], vec![unheld]] {
            let refused = compile(deduce)?;
            assert!(
                matches!(refused, Err(TypeError::TypeInference { .. })),
                "{refused:?}"
            );
        }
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
        // The heads of several are asked for, though each write is of its own variables.
        assert!(!compile(&[&title, &entity], Some("k"))??.splits_by_renaming());
        // The head of one write requires what the rule does.
        assert!(compile(&[&entity], Some("k"))??.splits_by_renaming());
        Ok(())
    }

    /// A rule that compiles is rebuilt where another derives a relation or a
    /// collection it reads, with the types it was accepted with: read where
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
        for derived in [&relation as &dyn Fn(&The) -> bool, &collection] {
            let read = rule.reading_derived(derived)?.expect("it reads one");
            // None for the field that is missing in every row, as before.
            assert_eq!(read.heads()?.len(), rule.heads()?.len());
            for head in rule.heads()? {
                assert!(head.rule.reading_derived(derived)?.is_some());
            }
        }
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
