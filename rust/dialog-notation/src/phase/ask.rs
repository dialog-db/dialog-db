//! What is asked: a `select` in the agreed spelling. It is no
//! definition of the design, so it is not expanded to a core form: each
//! fact it reads is resolved by the resolve phase
//! ([`super::resolve::body`]) and put as the engine reads it
//! ([`super::compile::engine_read`]), and the select is given to the
//! analyzer over those reads.
//!
//! The reads of one subject in one domain beside one that may be
//! missing are read as one ([`together`]).

use std::cell::RefCell;
use std::collections::BTreeMap;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

use super::claim::Relations;
use super::core::Member;
use super::{Refusal, apply, formula_parts, is_fact};

/// Whether any part of `tree` is written as a fact or as a formula of
/// the agreed spelling.
pub(crate) fn uses_facts(tree: &Syntax) -> bool {
    if is_fact(tree) || formula_parts(tree).is_some() {
        return true;
    }
    match tree {
        Syntax::Application(operator, operand) => {
            uses_facts(operator)
                || operand.items.iter().any(uses_facts)
                || operand.terms.values().any(uses_facts)
        }
        Syntax::Tuple(items) => items.iter().any(uses_facts),
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| uses_facts(key) || uses_facts(value)),
        _ => false,
    }
}

/// A `select` in the agreed spelling, its facts resolved and put as the
/// engine reads them; `None` for one that does not use it.
pub(crate) fn lower(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusal> {
    if tree.applies() != Some("select") || !uses_facts(tree) {
        return Ok(None);
    }
    let asking = Asking {
        relations,
        keys: RefCell::new(super::compile::Keys::default()),
    };
    let mut operand = tree.operand().cloned().unwrap_or_default();
    // A select reports its first part, and a report holds a value in each
    // field: a `_` in the value of a fact reported, `(select (?p :a/f32
    // _))`, is a variable of its own, which the report keeps and the
    // author asked nothing of. A `_` subject is left as it is: a read of
    // no one subject, which an election in it elects across.
    if let Some(Syntax::Application(_, fact)) =
        operand.items.first_mut().filter(|first| is_fact(first))
        && let Some(value) = fact.items.get_mut(1)
    {
        let mut blanks = 0;
        *value = unblanked(value, &mut blanks);
    }
    // A fact of several relations is reported as each relation and the
    // value it matched (A5): every part of a pattern the fact writes is
    // named, so that the row can say the whole value it matched, and
    // the row is the notation's own, a field a relation.
    let row = match operand.items.first() {
        Some(first) if !reports_a_group(&operand.items) => {
            asking.row(first, &super::joined(&Path::new(), [Segment::Item(0)]))?
        }
        _ => None,
    };
    if let Some(row) = &row {
        operand.items[0] = row.named.clone();
        for (at, taken) in row.taken.iter().enumerate() {
            operand.items.insert(1 + at, taken.clone());
        }
    }
    // Arithmetic whose operands are no one kind of number is refused at
    // the formula, as in a rule (`super::resolve::resolve`).
    if let Some((formula, error)) = super::view::arithmetic_misfit(&operand.items, &[], relations) {
        let at = operand
            .items
            .iter()
            .position(|item| *item == formula)
            .map(|at| vec![Segment::Item(at)])
            .unwrap_or_default();
        return Err((at, error));
    }
    if let Some((tie, error)) = super::resolve::tied_across_number_types(&operand.items, relations)
    {
        let at = operand
            .items
            .iter()
            .position(|item| *item == tie)
            .map(|at| vec![Segment::Item(at)])
            .unwrap_or_default();
        return Err((at, error));
    }
    // A read of no declared type whose variable a number is tied to is
    // read through the type the other reads give it, as in a rule (#1071).
    operand.items = super::resolve::hole_lenses(&operand.items, relations);
    // One value read as two types no value is of, as in a rule.
    if let Some((read, error)) = super::resolve::read_as_disjoint_types(&operand.items, relations) {
        let at = operand
            .items
            .iter()
            .position(|item| *item == read)
            .map(|at| vec![Segment::Item(at)])
            .unwrap_or_default();
        return Err((at, error));
    }
    // Arithmetic not of one number type, as in a rule.
    if let Some((formula, error)) =
        super::view::arithmetic_mixed(&operand.items, &[], &[], &[], relations)
    {
        let at = operand
            .items
            .iter()
            .position(|item| *item == formula)
            .map(|at| vec![Segment::Item(at)])
            .unwrap_or_default();
        return Err((at, error));
    }
    // A number written out that a comparison sets against a variable read
    // as a float is that float type's nearest value, as in a rule.
    if super::view::compares_a_number(&operand.items) {
        let types = super::view::bound_types(&operand.items, relations);
        for item in &mut operand.items {
            if let Some(near) = super::view::compared_nearest(item, &types) {
                *item = near;
            }
        }
    }
    let mut read = asking.premises(&operand.items, 0, &Path::new())?;
    // A select reports its first part. A fact of several relations asked
    // on its own reports each relation and reads them all. A fact
    // reported beside other premises is read too, as every other fact of
    // a select is: `(select (?b :board/name ?n) (?b :board/score* ?x))`
    // reads both and reports the name, and writing the report again as a
    // premise reads it once more, which answers the same.
    if let Some(row) = row {
        read.insert(0, row.report);
    } else if (operand.items.len() == 1 || operand.items.first().is_some_and(is_fact))
        && !reports_a_group(&operand.items)
        && read.len() > 1
        && let Some(first) = read.first().cloned()
    {
        read.insert(0, first);
    }
    Ok(Some(with(apply("select", read), &operand.terms)))
}

/// `tree`, a fact's value, with a `_` that is the value, or a member of
/// a record it is, a variable of its own, named so no author can write
/// it ([`crate::syntax::unwritten`]), `blanks` counting them. A `_`
/// inside any other value, a list or a set, is part of that value.
fn unblanked(tree: &Syntax, blanks: &mut usize) -> Syntax {
    match tree {
        Syntax::Blank => {
            *blanks += 1;
            Syntax::Variable(format!("_[{blanks}]"))
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| match super::member(key) {
                    Some(_) => (key.clone(), unblanked(value, blanks)),
                    None => (key.clone(), value.clone()),
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The field a row of several relations says the relation at `at` of
/// the fact under: `r0`, `r1`, in the order the fact writes them.
pub(crate) fn row_field(at: usize) -> String {
    format!("r{at}")
}

/// `value`, a pattern a fact's relation is matched by, with each part
/// it does not name named, at any depth: a blank, the members of a map it
/// does not name (a map in a fact is open, a record or a dictionary) and
/// the items of a list after `...`. `fresh` names each. Taken apart from
/// the whole value by an equality, which is closed, it matches what the
/// fact would. A set and a constant are left as they are.
fn named_pattern(value: &Syntax, fresh: &mut dyn FnMut() -> Syntax) -> Syntax {
    let dots =
        |part: &Syntax| matches!(part, Syntax::Reference(symbol) if symbol == crate::pattern::REST);
    match value {
        Syntax::Blank => fresh(),
        // A map in a fact is open, a record or a dictionary alike, at any
        // depth: the members it does not name are taken by `...`.
        Syntax::Map(entries) if !crate::select::is_set(value) => {
            let mut named: Vec<(Syntax, Syntax)> = entries
                .iter()
                .filter(|(key, _)| !dots(key))
                .map(|(key, member)| (key.clone(), named_pattern(member, fresh)))
                .collect();
            let rest = match entries.iter().find(|(key, _)| dots(key)) {
                Some((_, Syntax::Variable(rest))) => Syntax::Variable(rest.clone()),
                _ => fresh(),
            };
            named.push((Syntax::Reference(crate::pattern::REST.into()), rest));
            Syntax::Map(named)
        }
        Syntax::Tuple(items) => {
            let mut named = Vec::with_capacity(items.len() + 1);
            let mut at = 0;
            while at < items.len() {
                let item = &items[at];
                if dots(item) {
                    named.push(item.clone());
                    match items.get(at + 1) {
                        Some(Syntax::Variable(run)) => named.push(Syntax::Variable(run.clone())),
                        _ => named.push(fresh()),
                    }
                    break;
                }
                named.push(named_pattern(item, fresh));
                at += 1;
            }
            Syntax::Tuple(named)
        }
        other => other.clone(),
    }
}

/// Whether `items`, a select's, report a fold of a group another
/// premise binds (`super::fold`): `(?b :fold-… ?n)` first, and the fold
/// read optionally among the premises, its identity standing for a
/// group of none. The report is then said of what the premises bind,
/// and not read, or a group of none would have no row.
fn reports_a_group(items: &[Syntax]) -> bool {
    let relation = |item: &Syntax| {
        super::fact_parts(item).and_then(|(_, relation, _)| relation.as_label().map(str::to_string))
    };
    let Some((first, rest)) = items.split_first() else {
        return false;
    };
    let Some(name) = relation(first).filter(|name| name.starts_with("fold-")) else {
        return false;
    };
    rest.iter().any(|item| {
        relation(item).as_deref() == Some(name.as_str())
            && super::fact_parts(item)
                .is_some_and(|(_, _, value)| super::wrapped(&value, "option").is_some())
    })
}

/// `tree` with `terms` as its named parts.
fn with(mut tree: Syntax, terms: &BTreeMap<String, Syntax>) -> Syntax {
    if let Some(operand) = tree.operand_mut() {
        operand.terms = terms.clone();
    }
    tree
}

/// The fields of `read`, a read as the engine reads it.
fn fact_terms(read: &Syntax) -> BTreeMap<String, Syntax> {
    read.operand()
        .map(|operand| operand.terms.clone())
        .unwrap_or_default()
}

/// Whether a field of `terms` is read where it may be missing.
fn optional(terms: &BTreeMap<String, Syntax>) -> bool {
    terms.values().any(|term| {
        matches!(term, Syntax::Application(operator, _)
            if operator.as_label() == Some(crate::primitive::OPTIONAL))
    })
}

/// `read`, the premises as the engine reads them, with every read of a
/// subject in one domain read in one with a field of it that may be
/// missing: Dialog-DB refuses the rule that reports such a field read
/// beside another read of the subject's (`RequiredHeadFromOptional`,
/// `rust/dialog-query/src/rule/analyzer.rs:603`), and answers it read in
/// one.
fn together(read: Vec<Syntax>) -> Vec<Syntax> {
    let mut kept: Vec<Syntax> = Vec::new();
    let mut rest = read;
    while !rest.is_empty() {
        let mut first = rest.remove(0);
        if first
            .operand()
            .is_some_and(|operand| optional(&operand.terms))
        {
            let mut others = Vec::new();
            for other in std::mem::take(&mut rest) {
                match beside(&mut first, &other) {
                    Some(merged) => merged.extend(fact_terms(&other)),
                    None => others.push(other),
                }
            }
            rest = others;
            let mut earlier = Vec::new();
            for other in std::mem::take(&mut kept) {
                match beside(&mut first, &other) {
                    Some(merged) => merged.extend(fact_terms(&other)),
                    None => earlier.push(other),
                }
            }
            kept = earlier;
        }
        kept.push(first);
    }
    kept
}

/// The fields of `other`, where `read` is to be read beside them: both
/// reads of one subject in one domain, one of them of a field that may
/// be missing, and neither gathering (`(distinct ?x)` is a read of its
/// own, grouped by the rest).
fn beside<'a>(other: &'a mut Syntax, read: &Syntax) -> Option<&'a mut BTreeMap<String, Syntax>> {
    let gathers = |terms: &BTreeMap<String, Syntax>| {
        terms
            .values()
            .any(|term| super::wrapped(term, "distinct").is_some())
    };
    let (Syntax::Application(operator, operand), Syntax::Application(read_operator, read_operand)) =
        (&mut *other, read)
    else {
        return None;
    };
    let together = matches!(&**operator, Syntax::Reference(_))
        && operator == read_operator
        && operand.items == read_operand.items
        && operand.items.len() == 1
        && !gathers(&operand.terms)
        && !gathers(&read_operand.terms)
        && read_operand
            .terms
            .keys()
            .all(|key| !operand.terms.contains_key(key));
    together.then_some(&mut operand.terms)
}

/// A select's first part, a fact of several relations, as its row
/// reports it.
struct Row {
    /// The fact, each relation written with a pattern or `_` read whole
    /// into a variable of its own.
    named: Syntax,
    /// The row, of the notation's own relation, a field for each relation
    /// ([`row_field`]) holding what the relation matched.
    report: Syntax,
    /// For each relation written with a pattern, the pattern taken apart
    /// from the value read whole, every part of it named
    /// ([`named_pattern`]): `(?w = {:a 1 ... ?r})`.
    taken: Vec<Syntax>,
}

struct Asking<'a> {
    relations: &'a Relations,
    /// The keys of its reads of an entry at any key, each its own
    /// ([`super::compile::Keys`]).
    keys: RefCell<super::compile::Keys>,
}

impl Asking<'_> {
    /// The premises among `items` from `from`, as the analyzer reads
    /// them.
    fn premises(&self, items: &[Syntax], from: usize, base: &Path) -> Result<Vec<Syntax>, Refusal> {
        let mut read = Vec::new();
        for (index, item) in items.iter().enumerate().skip(from) {
            let at = super::joined(base, [Segment::Item(index)]);
            if let Some((Syntax::Variable(count), "count", Syntax::Variable(counted))) =
                formula_parts(item)
            {
                // A count is a read's term, or a field of a concept
                // grouped by the rest of its record.
                return Err((
                    at,
                    Error::Unsupported(format!(
                        "(?{count} count ?{counted}) in a select: a count is a read's term, \
                         `(?l :list/item* (count ?{count}))`, binding ?{count} to how many \
                         items ?l has, or a field of a concept, `(concept (?l :list/size {{:n \
                         (count ?t)}}) (?l :list/item* ?t))`"
                    )),
                ));
            }
            if is_fact(item) {
                for one in super::read::split(item, &at)? {
                    read.push(self.fact(&one)?);
                }
            } else if let Some((left, "!=", right)) = formula_parts(item) {
                // What holds where `=` does not: the notation's own.
                read.push(Syntax::Application(
                    Box::new(Syntax::Reference("!=".into())),
                    Parameters {
                        items: vec![left.clone()],
                        terms: BTreeMap::from([("is".into(), right.clone())]),
                    },
                ));
            } else if formula_parts(item).is_some() || super::typed(item).is_some() {
                let member = Member::at(item.clone(), at);
                let (premise, _) = super::resolve::premise(&member, self.relations)?;
                let lowered = super::compile::engine_premise(&premise)
                    .map_err(|error| (member.written(&[]), error))?;
                read.push(lowered);
            } else if item.applies() == Some("unless")
                && let Some(operand) = item.operand()
            {
                let inner = self.premises(&operand.items, 0, &at)?;
                read.push(with(apply("unless", inner), &operand.terms));
            } else {
                read.push(item.clone());
            }
        }
        Ok(together(read))
    }

    /// Where `first`, a select's first part, is a fact of several
    /// relations, the [`Row`] reporting it. `None` for any other part,
    /// and for a fact one of whose relations gathers or folds, which is
    /// reported by its first relation.
    fn row(&self, first: &Syntax, at: &Path) -> Result<Option<Row>, Refusal> {
        let Some(relations) = super::read::several(first) else {
            return Ok(None);
        };
        let Syntax::Application(subject, _) = first else {
            return Ok(None);
        };
        let mut count = 0;
        let mut fresh = || {
            count += 1;
            Syntax::Variable(crate::syntax::tagged("matched", &count.to_string()))
        };
        let subject = match &**subject {
            Syntax::Blank => fresh(),
            other => other.clone(),
        };
        let mut items = Vec::with_capacity(relations.len() * 2);
        let mut fields = BTreeMap::new();
        let mut taken = Vec::new();
        for (index, relation) in relations.iter().enumerate() {
            let Some(operand) = relation.operand() else {
                return Ok(None);
            };
            let [name, value] = operand.items.as_slice() else {
                return Ok(None);
            };
            let member = |value: Syntax| Member {
                form: Syntax::Application(
                    Box::new(subject.clone()),
                    Parameters {
                        items: vec![name.clone(), value],
                        terms: BTreeMap::new(),
                    },
                ),
                at: at.clone(),
                pair: Some(index),
                made: false,
            };
            // A keyed entry's map is its key and value, no record. A
            // pattern is taken apart as the claim reads it, a member that
            // may be missing by the type the claim gives it.
            let resolved = super::resolve::body(&member(value.clone()), self.relations)?;
            let entry = matches!(resolved.the, super::primitive::The::Entry { .. });
            // A relation written with a pattern is read whole, into a
            // variable of its own, and the pattern taken apart from that
            // value, every part of it named: the row says the value the
            // pattern matched.
            let mut take = |value: &Syntax, resolved: Option<&Syntax>| match value {
                Syntax::Blank => fresh(),
                Syntax::Map(_) | Syntax::Tuple(_) => {
                    let whole = fresh();
                    let written = match resolved {
                        Some(resolved @ (Syntax::Map(_) | Syntax::Tuple(_))) => resolved,
                        _ => value,
                    };
                    let pattern = named_pattern(written, &mut fresh);
                    taken.push(Syntax::Application(
                        Box::new(whole.clone()),
                        Parameters {
                            items: vec![Syntax::Reference("=".into()), pattern],
                            terms: BTreeMap::new(),
                        },
                    ));
                    whole
                }
                other => other.clone(),
            };
            let value = match (entry, value) {
                // A keyed entry's map is its key and its value: the value
                // is said as any relation's is, a blank or a pattern in it
                // taken whole; the key as written.
                (true, Syntax::Map(entries)) => {
                    let one = entries.len() == 1;
                    Syntax::Map(
                        entries
                            .iter()
                            .map(|(key, held)| {
                                let resolved = one.then_some(&resolved.is);
                                (key.clone(), take(held, resolved))
                            })
                            .collect(),
                    )
                }
                (true, other) => other.clone(),
                (false, value) => take(value, Some(&resolved.is)),
            };
            let fact = super::resolve::body(&member(value.clone()), self.relations)?;
            let reported = super::compile::engine_reported(&fact)
                .map_err(|error| (member(value.clone()).written(&[]), error))?;
            let Some(reported) = reported else {
                return Ok(None);
            };
            fields.insert(row_field(index), reported);
            items.push(name.clone());
            items.push(value);
        }
        let named = Syntax::Application(
            Box::new(subject.clone()),
            Parameters {
                items,
                terms: BTreeMap::new(),
            },
        );
        let report = Syntax::Application(
            Box::new(Syntax::Reference(crate::select::ROW.into())),
            Parameters {
                items: vec![subject],
                terms: fields,
            },
        );
        Ok(Some(Row {
            named,
            report,
            taken,
        }))
    }

    /// A fact of one relation read, as the analyzer reads it.
    fn fact(&self, member: &Member) -> Result<Syntax, Refusal> {
        let fact = super::resolve::body(member, self.relations)?;
        let fact = self.keys.borrow_mut().apart(&fact);
        super::compile::engine_read(&fact).map_err(|error| (member.written(&[]), error))
    }
}
