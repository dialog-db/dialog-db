//! The warning on a rule that adds to a number it reads.
//!
//! `(rule (?item :grocery/name _) (shop:corner :shop/size ?n) ({:of ?n :with
//! 1} math-sum ?more) … (assert (shop:corner :shop/size ?more)))` counts
//! items by hand. Each device the name of an item reaches runs it for
//! itself. So one item may be counted once a device, and where two devices
//! add at once each stores its own total and a read finds one of them. A rule
//! that deduces the count is right on all of them, since it stores nothing.
//!
//! A command is there on one device alone, so a rule that reads one is not
//! told of. Nor is a number in `:session`, which no other device has.

use std::collections::BTreeSet;

use crate::phase::claim::Relations;
use crate::phase::primitive::{Definition, Fact, Premise, The};
use crate::phase::resolve::is_channel;
use crate::phase::{fact_parts, keyword, typed_number};
use crate::syntax::{Parameters, Syntax};

/// What a rule that adds to a number it reads says.
pub(crate) struct Adds<'r> {
    /// The fact it stores the sum in.
    pub(crate) fact: &'r Fact,
    /// The attribute of it.
    pub(crate) the: &'r str,
    /// Whether it adds the number 1, so that it counts.
    counts: bool,
    /// The variables that hold the number read, and what comes of it.
    held: BTreeSet<String>,
}

/// The formulas that give another number each time they are given what they
/// gave.
const ADDING: [&str; 3] = ["math-sum", "math-difference", "math-product"];

fn variables(term: &Syntax) -> BTreeSet<String> {
    let mut found = Vec::new();
    term.variables(&mut found);
    found.into_iter().collect()
}

fn is_one(value: &Syntax) -> bool {
    let value = typed_number(value).map_or(value, |(_, number)| number);
    value.to_string() == "1"
}

/// Whether `fact` stays on the device it is written on.
fn stays(fact: &Fact) -> bool {
    fact.layer.as_label() == Some("session") || is_channel(&fact.layer)
}

/// What `rule` adds to a number it reads, where facts that sync have it do
/// so: `None` where it reads a command, and where it adds to nothing.
pub(crate) fn adds(rule: &Definition) -> Option<Adds<'_>> {
    let read: Vec<&Fact> = (rule.when.iter())
        .filter_map(|premise| match premise {
            Premise::Fact(fact) => Some(&**fact),
            _ => None,
        })
        .collect();
    if read.iter().any(|fact| is_channel(&fact.layer)) {
        return None;
    }
    rule.assert.iter().find_map(|fact| {
        let The::Attribute(the) = &fact.the else {
            return None;
        };
        if stays(fact) {
            return None;
        }
        let same = |read: &Fact| read.the == fact.the && read.of == fact.of;
        // Something else than the number has it add.
        if !read.iter().any(|read| !same(read) && !stays(read)) {
            return None;
        }
        let mut held: BTreeSet<String> = (read.iter().filter(|read| same(read)))
            .flat_map(|read| variables(&read.is))
            .collect();
        let mut added = BTreeSet::new();
        let mut counts = false;
        // In whatever order the premises stand.
        loop {
            let before = (held.len(), added.len());
            for premise in &rule.when {
                let (name, from, to) = match premise {
                    Premise::Formula {
                        name,
                        input,
                        output,
                    } => (name.as_str(), input, output),
                    Premise::Constraint { left, name, right } if name == "=" => ("=", left, right),
                    _ => continue,
                };
                let input = variables(from);
                if !input.is_disjoint(&held) {
                    held.extend(variables(to));
                }
                let adding = ADDING.contains(&name.trim_start_matches("dialog/"));
                if !input.is_disjoint(&added) || adding && !input.is_disjoint(&held) {
                    added.extend(variables(to));
                }
                if adding && name.ends_with("math-sum") {
                    counts |= matches!(from, Syntax::Map(entries)
                        if entries.iter().any(|(_, value)| is_one(value)));
                }
            }
            if (held.len(), added.len()) == before {
                break;
            }
        }
        (!variables(&fact.is).is_disjoint(&added)).then_some(Adds {
            fact,
            the,
            counts,
            held,
        })
    })
}

impl Adds<'_> {
    /// The rule to write in place of `written`, the author's own, where it
    /// counts by what its other conditions find:
    /// `(rule (deduce (shop:corner :shop/size (count ?item))) (?item
    /// :grocery/name _))`. `name` is what its relation is called.
    ///
    /// The number and what is worked out from it are left out, and so is a
    /// guard, an `unless` about a fact the rule stores itself. There is none
    /// where it is not certain what is counted, nor where the rule takes back
    /// what it counted.
    pub(crate) fn instead(&self, written: &Syntax, name: &str) -> Option<Syntax> {
        if !self.counts || written.applies() != Some("rule") {
            return None;
        }
        let parts = &written.operand()?.items;
        let facts = |word: &'static str| {
            let said = parts
                .iter()
                .filter(move |part| part.applies() == Some(word));
            said.filter_map(Syntax::operand).flat_map(|it| &it.items)
        };
        if facts("retract").next().is_some() {
            return None;
        }
        let stores = |fact: &Syntax| {
            let relation = |fact| fact_parts(fact).map(|(_, relation, _)| relation);
            relation(fact).is_some_and(|the| facts("assert").any(|it| relation(it) == Some(the)))
        };
        let mut guarded = BTreeSet::new();
        let mut when = Vec::new();
        for part in parts {
            let facts = part.operand().map(|it| it.items.as_slice());
            match part.applies() {
                Some("assert") => {}
                Some("unless") if facts.unwrap_or_default().iter().any(stores) => {
                    guarded.extend(variables(part));
                }
                _ if !variables(part).is_disjoint(&self.held) => {}
                _ => when.push(part),
            }
        }
        // What is counted: what the conditions are about, and where that is
        // of several things the one the guard is about.
        let subjects = variables(&self.fact.of);
        let mut about: BTreeSet<String> = when
            .iter()
            .filter_map(|part| match fact_parts(part)?.0? {
                Syntax::Variable(of) if !subjects.contains(of) => Some(of.clone()),
                _ => None,
            })
            .collect();
        if about.len() > 1 {
            about.retain(|name| guarded.contains(name));
        }
        let counted = match about.len() {
            1 => about.pop_first()?,
            _ => return None,
        };
        let apply = |word: &str, items| {
            Syntax::Application(
                Box::new(Syntax::Reference(word.into())),
                Parameters {
                    items,
                    terms: Default::default(),
                },
            )
        };
        let head = Syntax::Application(
            Box::new(self.fact.of.clone()),
            Parameters {
                items: vec![
                    keyword(name),
                    apply("count", vec![Syntax::Variable(counted)]),
                ],
                terms: Default::default(),
            },
        );
        let mut parts = vec![apply("deduce", vec![head])];
        parts.extend(when.into_iter().cloned());
        // One that no condition gives the subject of is no rule.
        let given: BTreeSet<String> = parts[1..].iter().flat_map(variables).collect();
        subjects.is_subset(&given).then(|| apply("rule", parts))
    }

    /// What the relation is called.
    pub(crate) fn name(&self, relations: &Relations) -> String {
        let claims = relations.kept_under(self.the);
        let names = claims.iter().map(|claim| claim.name.trim_end_matches('*'));
        names.min().unwrap_or(self.the).to_string()
    }
}
