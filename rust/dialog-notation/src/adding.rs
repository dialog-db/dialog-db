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
use crate::phase::fold::binds;
use crate::phase::primitive::{Definition, Fact, Premise, The};
use crate::phase::resolve::is_channel;
use crate::phase::{applied_layer, fact_parts, typed_number};
use crate::syntax::{Parameters, Syntax};
use crate::view::shape::branches::{Branches, Names, Premises, rooting};

/// What a rule that adds to a number it reads says.
pub(crate) struct Adds<'r> {
    /// The attribute of the number.
    pub(crate) the: &'r str,
}

/// The formulas that give another number each time they are given what they
/// gave.
const ADDING: [&str; 3] = ["math-sum", "math-difference", "math-product"];

fn variables(term: &Syntax) -> BTreeSet<String> {
    let mut found = Vec::new();
    term.variables(&mut found);
    found.into_iter().collect()
}

/// The condition a rule needs beside `when` to say which `subjects` there are,
/// where only what leads to `counted` does: that may be nothing.
fn rooted(subjects: &Names, counted: &str, when: &[&Syntax]) -> Option<Syntax> {
    let subject = subjects.first()?;
    let read: Vec<Vec<String>> = when
        .iter()
        .map(|part| variables(part).into_iter().collect())
        .collect();
    let binds: Vec<bool> = when.iter().map(|part| binds(part)).collect();
    let branches = Branches {
        read: &read,
        binds: &binds,
    };
    let all: Premises = (0..when.len()).collect();
    let shows = [Names::from([counted.to_string()])];
    let (moved, _) = branches.apart(&all, &all, &Premises::new(), subjects, &shows, &shows);
    let says = |at: &usize| binds[*at] && read[*at].contains(subject);
    let mut says = all.iter().filter(|at| says(at)).peekable();
    let first = **says.peek()?;
    let free = says.all(|at| moved.contains(at));
    free.then(|| rooting(when[first], subject))
}

fn is_one(value: &Syntax) -> bool {
    let value = typed_number(value).map_or(value, |(_, number)| number);
    value.to_string() == "1"
}

/// The number and the sum of `({:of ?n :with 1} math-sum ?more)`, a written 1
/// added to a variable.
fn one_more(part: &Syntax) -> Option<(&Syntax, &Syntax)> {
    let Syntax::Application(input, output) = part else {
        return None;
    };
    let (Syntax::Map(entries), [Syntax::Reference(name), sum @ Syntax::Variable(_)]) =
        (&**input, output.items.as_slice())
    else {
        return None;
    };
    if name.trim_start_matches("dialog/") != "math-sum" || !output.terms.is_empty() {
        return None;
    }
    match entries.as_slice() {
        [(_, number @ Syntax::Variable(_)), (_, one)]
        | [(_, one), (_, number @ Syntax::Variable(_))]
            if is_one(one) && number != sum =>
        {
            Some((number, sum))
        }
        _ => None,
    }
}

/// The subject, the relation and the value of a fact that names no layer and
/// no `*`.
fn plain(fact: &Syntax) -> Option<(&Syntax, &Syntax, Syntax)> {
    let (of, the, is) = fact_parts(fact)?;
    let starred = the.as_label().is_none_or(|name| name.ends_with('*'));
    (applied_layer(fact).is_none() && !starred).then_some((of?, the, is))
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
        // A number in another layer is another number.
        let named = |layer: &Syntax| layer.as_label().map(str::to_string);
        let same = |read: &Fact| {
            read.the == fact.the
                && read.of == fact.of
                && (named(&read.layer).zip(named(&fact.layer))).is_none_or(|(one, of)| one == of)
        };
        // Something else than the number has it add.
        if !read.iter().any(|read| !same(read) && !stays(read)) {
            return None;
        }
        let mut held: BTreeSet<String> = (read.iter().filter(|read| same(read)))
            .flat_map(|read| variables(&read.is))
            .collect();
        let mut added = BTreeSet::new();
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
            }
            if (held.len(), added.len()) == before {
                break;
            }
        }
        (!variables(&fact.is).is_disjoint(&added)).then_some(Adds { the })
    })
}

impl Adds<'_> {
    /// The rule to write in place of `written`, the author's own:
    /// `(rule (deduce (shop:corner :shop/size (count ?item))) (?item
    /// :grocery/name _))`.
    ///
    /// It is given for one shape alone, in which it surely finds what the
    /// author's counts, and for no other: the rule reads the number `?n`, adds
    /// a written 1 to it, stores the sum as the same fact, and neither number
    /// stands anywhere else. It stores nothing more but a mark on what it
    /// counted, which is also its guard, `(unless (?item :grocery/counted
    /// _))`. Without a guard, its conditions are about one thing alone.
    /// Everything else it says is a condition, and is kept.
    pub(crate) fn instead(&self, written: &Syntax) -> Option<Syntax> {
        let operand = written.operand()?;
        if written.applies() != Some("rule") || !operand.terms.is_empty() {
            return None;
        }
        let (mut stored, mut unless, mut when) = (Vec::new(), Vec::new(), Vec::new());
        for part in &operand.items {
            let facts = &part.operand()?.items;
            match part.applies() {
                Some("assert") => stored.extend(facts),
                Some("retract") => return None,
                Some("unless") => unless.push(part),
                _ => when.push(part),
            }
        }
        // The sum, and what it is the sum of.
        let (at, number, sum) = when.iter().enumerate().find_map(|(at, part)| {
            let (number, sum) = one_more(part)?;
            Some((at, number, sum))
        })?;
        when.remove(at);
        let place = |fact: &Syntax| plain(fact).map(|(of, the, _)| (of.clone(), the.clone()));
        let of_value = |facts: &[&Syntax], value: &Syntax| {
            facts
                .iter()
                .position(|fact| plain(fact).is_some_and(|(.., is)| is == *value))
        };
        let read = place(when.remove(of_value(&when, number)?))?;
        let total = stored.remove(of_value(&stored, sum)?);
        if place(total)? != read {
            return None;
        }
        let (subject, relation) = read;
        // The guard: that what is stored beside the sum is not so yet.
        let guard = match stored.as_slice() {
            [] => None,
            [mark] => {
                let (of, the, is) = plain(mark)?;
                let guards = |part: &&Syntax| match part.operand().map(|it| it.items.as_slice()) {
                    Some([fact]) => plain(fact).is_some_and(|(guarded, by, value)| {
                        guarded == of
                            && by == the
                            && (value == Syntax::Blank || value == is && variables(&is).is_empty())
                    }),
                    _ => false,
                };
                unless.remove(unless.iter().position(guards)?);
                Some(of)
            }
            _ => return None,
        };
        when.extend(unless);
        let used: BTreeSet<String> = when.iter().flat_map(|part| variables(part)).collect();
        let numbers = variables(number).into_iter().chain(variables(sum));
        let subjects = variables(&subject);
        if numbers.into_iter().any(|name| used.contains(&name)) || !subjects.is_subset(&used) {
            return None;
        }
        let counted = match guard {
            Some(Syntax::Variable(of)) => of.clone(),
            Some(_) => return None,
            None => {
                let mut others = used.difference(&subjects);
                let one = others.next()?.clone();
                if others.next().is_some() {
                    return None;
                }
                one
            }
        };
        // What is counted is what a condition is about, or finds.
        let found = |part: &&Syntax| {
            part.applies() != Some("unless")
                && fact_parts(part).is_some_and(|(of, _, is)| {
                    let counted = Syntax::Variable(counted.clone());
                    of == Some(&counted) || is == counted
                })
        };
        if subjects.contains(&counted) || !when.iter().any(found) {
            return None;
        }
        let apply = |word: &str, items| {
            Syntax::Application(
                Box::new(Syntax::Reference(word.into())),
                Parameters {
                    items,
                    terms: Default::default(),
                },
            )
        };
        let line = rooted(&subjects, &counted, &when);
        let head = Syntax::Application(
            Box::new(subject),
            Parameters {
                items: vec![relation, apply("count", vec![Syntax::Variable(counted)])],
                terms: Default::default(),
            },
        );
        let mut parts = vec![apply("deduce", vec![head])];
        parts.extend(line);
        parts.extend(when.into_iter().cloned());
        Some(apply("rule", parts))
    }

    /// What the relation is called.
    pub(crate) fn name(&self, relations: &Relations) -> String {
        let claims = relations.kept_under(self.the);
        let names = claims.iter().map(|claim| claim.name.trim_end_matches('*'));
        names.min().unwrap_or(self.the).to_string()
    }
}
