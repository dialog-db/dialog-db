//! What is asked: a `select`, and a `query`, in the agreed spelling.
//! Neither is a definition of the design, so neither is expanded to a
//! core form: each fact it reads is resolved by the resolve phase
//! ([`super::resolve::body`]) and put as the engine reads it
//! ([`super::compile::engine_read`]), and the analyzer's query machinery
//! is given the `select` or the `query` over those reads.
//!
//! A query's head, `(?t :todo/card {:title ?x})`, and a use of a query,
//! are given to that machinery as it names a query, `(todo/card ?t is:
//! ?r)`: a query has no primitive form (`guide/src/definitions.md` has
//! none), and the machinery that answers one is the analyzer's.

use std::cell::Cell;
use std::collections::BTreeMap;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

use super::claim::Relations;
use super::core::Member;
use super::{Refusal, apply, formula_parts, is_fact, member, option};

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

/// A `select` or a `query` in the agreed spelling, its facts resolved
/// and put as the engine reads them; `None` for one that does not use
/// it.
pub(crate) fn lower(tree: &Syntax, relations: &Relations) -> Result<Option<Syntax>, Refusal> {
    if !matches!(tree.applies(), Some("select" | "query")) || !uses_facts(tree) {
        return Ok(None);
    }
    let asking = Asking {
        relations,
        fresh: Cell::new(0),
    };
    let operand = tree.operand().cloned().unwrap_or_default();
    match tree.applies() {
        Some("select") => {
            let mut read = asking.premises(&operand.items, 0, &Path::new())?;
            // A select reports its first part. A fact of several
            // relations asked on its own reports its first relation and
            // reads them all.
            if operand.items.len() == 1
                && read.len() > 1
                && let Some(first) = read.first().cloned()
            {
                read.insert(0, first);
            }
            Ok(Some(with(apply("select", read), &operand.terms)))
        }
        _ => {
            let Some(head) = operand.items.first() else {
                return Ok(None);
            };
            if !is_fact(head) {
                let mut items = vec![head.clone()];
                items.extend(asking.premises(&operand.items, 1, &Path::new())?);
                return Ok(Some(with(apply("query", items), &operand.terms)));
            }
            // What follows the head and is no premise is about the
            // query: `:route/path "/todos"`.
            let mut from = 1;
            while from + 1 < operand.items.len()
                && !matches!(operand.items[from], Syntax::Application(..))
            {
                from += 2;
            }
            let mut premises = asking.premises(&operand.items, from, &Path::new())?;
            let (head, answer) = asking.head(head)?;
            premises.extend(answer);
            let mut items = vec![head];
            items.extend(premises);
            Ok(Some(with(apply("query", items), &operand.terms)))
        }
    }
}

/// `tree` with `terms` as its named parts.
fn with(mut tree: Syntax, terms: &BTreeMap<String, Syntax>) -> Syntax {
    if let Some(operand) = tree.operand_mut() {
        operand.terms = terms.clone();
    }
    tree
}

/// What `(distinct x)` or `(option x)` holds, or `x` itself.
fn bare(written: &Syntax) -> Syntax {
    super::wrapped(written, "distinct")
        .or_else(|| option(written))
        .cloned()
        .unwrap_or_else(|| written.clone())
}

struct Asking<'a> {
    relations: &'a Relations,
    fresh: Cell<usize>,
}

impl Asking<'_> {
    /// A variable of the asking's own.
    fn fresh(&self, what: &str) -> String {
        let next = self.fresh.get() + 1;
        self.fresh.set(next);
        format!("{what}-{next}")
    }

    /// The premises among `items` from `from`, as the analyzer reads
    /// them.
    fn premises(&self, items: &[Syntax], from: usize, base: &Path) -> Result<Vec<Syntax>, Refusal> {
        let mut read = Vec::new();
        for (index, item) in items.iter().enumerate().skip(from) {
            let at = super::joined(base, [Segment::Item(index)]);
            if is_fact(item) {
                for one in super::expand::split(item, &at)? {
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
        Ok(read)
    }

    /// A fact of one relation read, as the analyzer reads it.
    fn fact(&self, member: &Member) -> Result<Syntax, Refusal> {
        match super::resolve::body(member, self.relations)? {
            Ok(fact) => super::compile::engine_read(&fact, false)
                .map_err(|error| (member.written(&[]), error)),
            Err(Some(query)) => {
                let Syntax::Application(subject, operand) = &member.form else {
                    return Ok(member.form.clone());
                };
                let value = operand.items.get(1).cloned().unwrap_or(Syntax::Blank);
                Ok(Syntax::Application(
                    Box::new(Syntax::Reference(query)),
                    Parameters {
                        items: vec![(**subject).clone()],
                        terms: BTreeMap::from([("is".into(), value)]),
                    },
                ))
            }
            Err(None) => Ok(member.form.clone()),
        }
    }

    /// The head a query in the agreed spelling is asked by, and what it
    /// adds to its premises to answer it: `(query (?t :todo/card {:title
    /// ?x}) …)` is `(query (todo/card ?t is: ?r) … (is ?r {:title ?x}))`.
    fn head(&self, head: &Syntax) -> Result<(Syntax, Vec<Syntax>), Refusal> {
        let refused = || {
            (
                vec![Segment::Item(0)],
                Error::Refused(format!(
                    "{head} is no head of a query: it is one relation of one subject, `(?t \
                     :todo/card {{:title ?x}})`"
                )),
            )
        };
        let Syntax::Application(subject, operand) = head else {
            return Err(refused());
        };
        let [relation, value] = operand.items.as_slice() else {
            return Err(refused());
        };
        let name = relation.as_label().ok_or_else(refused)?.to_string();
        let mut terms = BTreeMap::new();
        let mut answer = Vec::new();
        match value {
            Syntax::Map(entries) => {
                let record = Syntax::Variable(self.fresh("record"));
                let entries = entries
                    .iter()
                    .map(|(key, member_value)| {
                        let key = match member(key) {
                            Some(name) if super::is_type_word(name) => super::keyword(name),
                            _ => key.clone(),
                        };
                        (key, bare(member_value))
                    })
                    .collect();
                answer.push(apply("is", vec![record.clone(), Syntax::Map(entries)]));
                terms.insert("is".to_string(), record);
            }
            value => {
                terms.insert("is".to_string(), bare(value));
            }
        }
        Ok((
            Syntax::Application(
                Box::new(Syntax::Reference(name)),
                Parameters {
                    items: vec![(**subject).clone()],
                    terms,
                },
            ),
            answer,
        ))
    }
}
