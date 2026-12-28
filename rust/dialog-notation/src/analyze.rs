//! Analysis: the second phase, from syntax trees to analyzed trees.
//!
//! The analyzer is given the trees a document parsed to. A rule about
//! syntax among them is kept as a definition; every other tree is
//! rewritten by the definitions in force until it is a rule of the
//! primitive. What comes back is those rules, the analyzed trees, and
//! what the definitions said about the document.
//!
//! The definitions are held here, in memory. They are to be read from a
//! replica, which is why this phase and not the others is the one that
//! reads a database.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::diagnostic::{Diagnostic, Severity};
use crate::phase::claim::{Concept, Defined, Derivation, Told, Type, Wanted, reads};
use crate::primitive::{QUASIQUOTE, QUOTE};
use crate::written::{Path, Segment};
use crate::{Error, Syntax};
use dialog_corpus::{Entity, Value};

mod names;
use names::Names;

/// What analysis made of a document.
///
/// Plumbing: an embedder applies a document with [`stage`](crate::stage)
/// and [`answer`](crate::answer), and should prefer them over this.
#[derive(Clone, Debug, PartialEq)]
pub struct Analysis {
    /// The analyzed trees: every one a rule of the primitive forms, in the order
    /// their forms were written. None when any tree of the document is
    /// refused.
    pub analyzed: Vec<Syntax>,
    /// For each analyzed tree, which tree of the document it came of.
    pub origin: Vec<usize>,
    /// Each tree of the document that came to a rule an earlier tree
    /// came to as well, a rule or a concept written again, with
    /// that earlier tree: the rule is analyzed once, at the earlier tree.
    /// A write written again is analyzed again, in its place.
    pub repeats: Vec<(usize, usize)>,
    /// Everything there is to say about the document, each with the
    /// way to the form it is about: every refusal, in the order of
    /// their trees, and then what the definitions said without
    /// refusing.
    pub diagnostics: Vec<Diagnostic>,
}

impl Analysis {
    /// The refusals: the diagnostics that are errors.
    pub fn refusals(&self) -> impl Iterator<Item = &Diagnostic> {
        self.diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.severity() == Severity::Error)
    }
}

/// The state of the agreed pipeline carried across documents.
#[derive(Clone, Debug, Default)]
struct State {
    relations: crate::phase::Relations,
    words: crate::phase::Words,
    policies: crate::view::policy::Policies,
    document_claims: Vec<(usize, crate::phase::Claim)>,
    sent: Vec<(usize, String)>,
    handled: BTreeSet<String>,
    origin: Vec<usize>,
    repeats: Vec<(usize, usize)>,
    /// The core forms each form of the document last read came to.
    cores: BTreeMap<usize, Vec<Arc<crate::phase::Core>>>,
    skipping: BTreeMap<usize, Error>,
    /// The forms of the document read next that count as not written
    /// ([`Analyzer::pass_over`]).
    passing: BTreeSet<usize>,
}

impl State {
    fn check(&mut self, trees: Vec<Syntax>) -> (Vec<Syntax>, Vec<Diagnostic>) {
        let skipping = std::mem::take(&mut self.skipping);
        let passing = std::mem::take(&mut self.passing);
        let unskipped: Vec<Syntax> = trees
            .iter()
            .enumerate()
            .map(
                |(at, tree)| match skipping.contains_key(&at) || passing.contains(&at) {
                    true => Syntax::Blank,
                    false => tree.clone(),
                },
            )
            .collect();
        let phased = crate::phase::document::read(&unskipped, &mut self.relations, &self.words);
        self.document_claims = phased.declared;
        self.cores = phased.cores;
        self.origin.clear();
        self.repeats.clear();
        let mut done: BTreeMap<usize, Vec<Syntax>> = BTreeMap::new();
        let mut refused: BTreeMap<usize, Vec<Diagnostic>> = BTreeMap::new();
        for (at, tree) in trees.iter().enumerate() {
            if passing.contains(&at) {
                continue;
            }
            if let Some(error) = skipping.get(&at) {
                refused.insert(
                    at,
                    vec![Diagnostic::refused(
                        Some(tree.clone()),
                        vec![Segment::Item(at)],
                        error.clone(),
                    )],
                );
                continue;
            }
            let mut sized = Vec::new();
            sized_floats(tree, &mut vec![Segment::Item(at)], &mut sized);
            if !sized.is_empty() {
                let said = |(way, word): (Path, String)| {
                    let form = Some(Syntax::Reference(word.clone()));
                    Diagnostic::refused(form, way, Error::SizedFloat(word))
                };
                refused.insert(at, sized.into_iter().map(said).collect());
                continue;
            }
            let parts = unbuilt(tree, &self.words);
            if !parts.is_empty() {
                let said = |(part, error): (&Syntax, Error)| {
                    Diagnostic::refused(Some(part.clone()), vec![Segment::Item(at)], error)
                };
                refused.insert(at, parts.into_iter().map(said).collect());
                continue;
            }
            if let Some(refusal) = phased.refused.get(&at) {
                refused.insert(at, refusal.clone());
                continue;
            }
            if phased.claims.contains(&at) {
                done.insert(at, Vec::new());
                continue;
            }
            if let Some(primitive) = phased.primitive.get(&at) {
                let mut reserved: Vec<Error> = Vec::new();
                for error in primitive.iter().filter_map(crate::compile::write_refusal) {
                    if !reserved.contains(&error) {
                        reserved.push(error);
                    }
                }
                if !reserved.is_empty() {
                    let said = |error| {
                        let way = vec![Segment::Item(at)];
                        Diagnostic::refused(Some(tree.clone()), way, error)
                    };
                    refused.insert(at, reserved.into_iter().map(said).collect());
                    continue;
                }
                let mut primitive = primitive.clone();
                if let Some(folds) = phased.folds.get(&at) {
                    primitive.splice(0..0, folds.iter().cloned());
                }
                done.insert(at, primitive);
                continue;
            }
            refused.insert(
                at,
                vec![Diagnostic::refused(
                    Some(tree.clone()),
                    vec![Segment::Item(at)],
                    Error::Unknown(tree.to_string()),
                )],
            );
        }
        // The forms that define a rule: a rule's retraction written again
        // after one retracts again, as the rule may be defined between. A
        // form passed over is one too, given back once this is read.
        let defining: BTreeSet<usize> = done
            .iter()
            .filter(|(at, _)| trees[**at].applies() != Some("select"))
            .filter(|(_, rules)| rules.iter().any(defines))
            .map(|(at, _)| *at)
            .chain(passing.iter().copied())
            .collect();
        let mut primitives = Vec::new();
        // Where each tree kept stands among `primitives`, by its number
        // ([`crate::syntax::numbered`]), in the order kept: a rule given
        // again is found among the few of its number, not by comparing
        // it with every rule before it.
        let mut numbered: std::collections::HashMap<u64, Vec<usize>> =
            std::collections::HashMap::new();
        for (at, rules) in done {
            // A select answers as it is written, by the relation its head
            // names, so one is a repeat only of the same select: two may
            // come to one rule and name two claims of one attribute. It
            // repeats the first form written alike, itself where none is.
            let alike = (trees[at].applies() == Some("select")).then(|| {
                trees[..at]
                    .iter()
                    .position(|earlier| *earlier == trees[at])
                    .unwrap_or(at)
            });
            let folds = phased.folds.get(&at);
            for rule in rules {
                let own_fold = folds.is_some_and(|folds| folds.contains(&rule));
                // A fold's rule is stored beside the form that reads it,
                // so a repeat of that form keeps its own; a select's head
                // fold's is laid over that select alone, and a repeat of
                // the select is a repeat of its rule too.
                let stored_fold = own_fold && !phased.laid.contains(&at);
                let number = crate::syntax::numbered(&rule);
                let kept = numbered.get(&number).and_then(|same: &Vec<usize>| {
                    same.iter().copied().find(|kept| {
                        let origin = self.origin[*kept];
                        primitives[*kept] == rule
                            && alike.is_none_or(|first| origin == first || origin == at)
                    })
                });
                // An effect a revoke between may take is no repeat: it is
                // installed again, and a revoke that left it leaves it the
                // one rule it is. Which names it goes by a branch says, so
                // any revoke that finds it counts.
                let revoked = kept.is_some()
                    && primitives
                        .iter()
                        .rev()
                        .take_while(|kept| **kept != rule)
                        .filter_map(revokes)
                        .any(|trigger| found_by(&rule, trigger));
                match kept {
                    _ if revoked => {
                        numbered.entry(number).or_default().push(primitives.len());
                        primitives.push(rule);
                        self.origin.push(at);
                    }
                    Some(first) if stored_fold && self.origin[first] != at => {
                        numbered.entry(number).or_default().push(primitives.len());
                        primitives.push(rule);
                        self.origin.push(at);
                    }
                    Some(first)
                        if matches!(
                            rule.applies(),
                            Some(crate::compile::UNRULED | crate::compile::REVOKED)
                        ) && defining.range(self.origin[first]..at).next().is_some() =>
                    {
                        primitives.push(rule);
                        self.origin.push(at);
                    }
                    Some(first) if !writes(&rule) => {
                        let earlier = self.origin[first];
                        if earlier != at && !self.repeats.contains(&(at, earlier)) {
                            self.repeats.push((at, earlier));
                        }
                    }
                    _ => {
                        numbered.entry(number).or_default().push(primitives.len());
                        primitives.push(rule);
                        self.origin.push(at);
                    }
                }
            }
        }
        self.record_sends(&primitives);
        // The warnings on the forms taken, after the refusals.
        let warned: Vec<Diagnostic> = phased
            .warned
            .into_iter()
            .filter(|(at, _)| !refused.contains_key(at))
            .flat_map(|(at, said)| said.into_iter().map(move |said| (at, said)))
            .map(|(at, said)| {
                Diagnostic::warned(Some(trees[at].clone()), vec![Segment::Item(at)], said)
            })
            .collect();
        let mut diagnostics: Vec<Diagnostic> = refused.into_values().flatten().collect();
        diagnostics.extend(warned);
        (primitives, diagnostics)
    }

    /// Record the sends this document makes, each by the tree that makes it
    /// and the attribute it writes, omitting commands referenced by view
    /// handlers.
    fn record_sends(&mut self, primitives: &[Syntax]) {
        use crate::phase::primitive::{Definition, Premise, The};
        let definitions: Vec<(usize, Definition)> = primitives
            .iter()
            .zip(&self.origin)
            .filter_map(|(form, at)| Some((*at, Definition::read(form).ok()?)))
            .collect();
        fn handled(
            markup: &Syntax,
            relations: &crate::phase::Relations,
            into: &mut BTreeSet<String>,
        ) {
            match markup {
                data if crate::phase::is_data(data) => {}
                Syntax::Application(operator, operand) => {
                    let name = match operator.as_ref() {
                        Syntax::Reference(name) => Some(name.as_str()),
                        other => other.as_label(),
                    };
                    if let Some(name) = name {
                        for claim in relations.claims(name) {
                            into.insert(claim.the.clone());
                        }
                    }
                    handled(operator, relations, into);
                    operand
                        .items
                        .iter()
                        .for_each(|item| handled(item, relations, into));
                    operand
                        .terms
                        .values()
                        .for_each(|term| handled(term, relations, into));
                }
                Syntax::Tuple(items) => {
                    items.iter().for_each(|item| handled(item, relations, into))
                }
                Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                    handled(key, relations, into);
                    handled(value, relations, into);
                }),
                _ => {}
            }
        }
        for (_, definition) in &definitions {
            for premise in definition.when.iter().chain(&definition.unless) {
                if let Premise::Constraint { right, .. } = premise {
                    handled(right, &self.relations, &mut self.handled);
                }
            }
            for fact in definition.assert.iter().chain(&definition.retract) {
                if let Syntax::Map(_) | Syntax::Tuple(_) = &fact.is {
                    handled(&fact.is, &self.relations, &mut self.handled);
                }
            }
        }
        self.sent.clear();
        for (at, definition) in &definitions {
            if definition.kind == crate::phase::core::Kind::Deduce {
                continue;
            }
            for fact in &definition.assert {
                let (Some(crate::primitive::CHANNEL), The::Attribute(attribute)) =
                    (fact.layer.as_label(), &fact.the)
                else {
                    continue;
                };
                // A command sent where it stands holds the entity its
                // relation and payload derive; one a rule sends holds the
                // variable a premise derives it into.
                let invoked = crate::phase::subject::derives(fact)
                    || definition.when.iter().any(|premise| {
                        matches!(
                            premise,
                            Premise::Formula { input: Syntax::Map(entries), name, output }
                                if name == "entity-from"
                                    && *output == fact.of
                                    && matches!(output, Syntax::Variable(_))
                                    && entries.iter().any(|(key, _)| {
                                        crate::phase::member(key) == Some("relation")
                                    })
                        )
                    });
                if !invoked || self.handled.contains(attribute) {
                    continue;
                }
                let sent = (*at, attribute.clone());
                if !self.sent.contains(&sent) {
                    self.sent.push(sent);
                }
            }
        }
    }
}

/// Each spelling in `tree` the design records and this release does not
/// build, in the order written, and what it is ([`Error::Unbuilt`]): a ranked
/// sentinel, an application of a list of values to a variable,
/// `([:draft :published] ?state)` (A2), wherever it does not type the
/// value of a read ([`read_listings`]); and a layer elected by a variant
/// of its own, `:in (max ?layer)` or `:in (min ?layer)`. What is quoted
/// is not a form. A list of cases in what is written types no read, and is
/// refused as that ([`Error::TypesNoRead`]).
fn unbuilt<'a>(tree: &'a Syntax, words: &crate::phase::Words) -> Vec<(&'a Syntax, Error)> {
    let mut found = Vec::new();
    let mut typing = Vec::new();
    read_listings(tree, words, &mut typing);
    let mut open = vec![tree];
    while let Some(part) = open.pop() {
        if typing.iter().any(|listed| std::ptr::eq(*listed, part)) {
            continue;
        }
        let Syntax::Application(operator, operand) = part else {
            match part {
                Syntax::Map(entries) => {
                    for (key, value) in entries.iter().rev() {
                        open.push(value);
                        open.push(key);
                    }
                }
                Syntax::Tuple(items) => open.extend(items.iter().rev()),
                _ => {}
            }
            continue;
        };
        if matches!(part.applies(), Some(QUOTE | QUASIQUOTE)) {
            continue;
        }
        // A list equated to a variable, `([:h1 ?t] = ?h)`, binds it as
        // `(?h = [:h1 ?t])` does: it elects nothing.
        let equated = matches!(operand.items.first(), Some(Syntax::Reference(word)) if word == "=");
        if matches!(&**operator, Syntax::Tuple(_)) && !equated {
            if let Some((_, typed)) = crate::phase::listing(part)
                && written(tree, words).iter().any(|write| holds(write, part))
            {
                // A statement has no premise for the listing to move to, and
                // a blank names nothing a premise could bind.
                let instead = match (tree.word(), typed) {
                    (Some("assert" | "retract"), _) => {
                        "write the value here, such as one of the cases".to_string()
                    }
                    (_, Syntax::Blank) => format!(
                        "write a variable here, `?v`, and `{}` in the premise that reads it",
                        part.to_string().replacen(" _)", " ?v)", 1)
                    ),
                    (_, typed) => {
                        format!("write `{typed}` here, and `{part}` in the premise that reads it")
                    }
                };
                found.push((part, Error::TypesNoRead(part.to_string(), instead)));
                continue;
            }
            let what = "a ranked sentinel, an election by the order of a list of values (A2)";
            found.push((part, Error::Unbuilt(part.to_string(), what.into())));
            continue;
        }
        let elected = |layer: &&Syntax| matches!(layer.applies(), Some("max" | "min"));
        let after_in = operand
            .items
            .windows(2)
            .find(|pair| pair[0].to_string() == ":in" && elected(&&pair[1]))
            .map(|pair| &pair[1]);
        if let Some(layer) = operand.terms.get("in").filter(elected).or(after_in) {
            let what = "a layer elected by a variant of its own; read the layer bare for the value \
                        elected across layers, or bind it by another premise";
            found.push((layer, Error::Unbuilt(layer.to_string(), what.into())));
        }
        open.push(operator);
        open.extend(operand.terms.values().rev());
        open.extend(operand.items.iter().rev());
    }
    found
}

/// Whether `rule`, a primitive tree, defines a rule, installed once however
/// often it is written.
fn defines(rule: &Syntax) -> bool {
    crate::phase::primitive::Definition::read(rule).is_ok() && !writes(rule)
}

/// The parts of `tree` that say what is written, where no value is read: the
/// head of a `deduce` or of a view, its markup with it, and what an effect,
/// an `induce` or a statement asserts and retracts. The head of a concept is
/// none of them: a list of values there is the ranked sentinel.
fn written<'a>(tree: &'a Syntax, words: &crate::phase::Words) -> Vec<&'a Syntax> {
    let Syntax::Application(_, operand) = tree else {
        return Vec::new();
    };
    let write = |word: Option<&str>| matches!(word, Some("assert" | "retract"));
    match tree.word() {
        word if write(word) => operand.items.iter().collect(),
        Some("effect") => operand
            .items
            .iter()
            .filter(|item| write(item.applies()))
            .collect(),
        Some("deduce" | "induce") => {
            let head = operand.items.first();
            match head {
                Some(Syntax::Map(entries)) => entries
                    .iter()
                    .filter(|(key, _)| write(key.as_label()))
                    .map(|(_, clause)| clause)
                    .collect(),
                _ => head
                    .into_iter()
                    .chain(
                        operand
                            .terms
                            .iter()
                            .filter(|(key, _)| write(Some(key)))
                            .map(|(_, clause)| clause),
                    )
                    .collect(),
            }
        }
        Some(word) if words.builtin(word).is_some() => operand.items.first().into_iter().collect(),
        _ => Vec::new(),
    }
}

/// Whether `part` is `tree` or stands within it, but for the layer a fact
/// names: a listing typing one is not built in a premise either.
fn holds(tree: &Syntax, part: &Syntax) -> bool {
    std::ptr::eq(tree, part)
        || match tree {
            Syntax::Map(entries) => entries
                .iter()
                .any(|(key, value)| holds(key, part) || holds(value, part)),
            Syntax::Tuple(items) => items.iter().any(|item| holds(item, part)),
            Syntax::Application(operator, operand) => {
                let layer = |at: usize| {
                    at.checked_sub(1)
                        .and_then(|before| operand.items[before].as_label())
                        .is_some_and(|key| key == "in")
                };
                holds(operator, part)
                    || operand
                        .items
                        .iter()
                        .enumerate()
                        .any(|(at, item)| !layer(at) && holds(item, part))
                    || operand
                        .terms
                        .iter()
                        .any(|(key, term)| key != "in" && holds(term, part))
            }
            _ => false,
        }
}

/// Into `found`, each part of `tree` that types the value of a read by a
/// listing, `(?t :todo/state ([:done :todo] ?state))`, or a member of its
/// record, of any relation the fact says: in a premise of a definition, of
/// a view or of a select, within `unless` there, and in the `:when` of a
/// definition written by its clauses. In a head, a write or a
/// macro's clause the same form types no read.
fn read_listings<'a>(tree: &'a Syntax, words: &crate::phase::Words, found: &mut Vec<&'a Syntax>) {
    fn value<'a>(written: &'a Syntax, found: &mut Vec<&'a Syntax>) {
        let written = crate::phase::option(written).unwrap_or(written);
        if crate::phase::listing(written).is_some() {
            found.push(written);
        } else if let Syntax::Map(entries) = written {
            entries.iter().for_each(|(_, member)| value(member, found));
        }
    }
    fn premise<'a>(written: &'a Syntax, found: &mut Vec<&'a Syntax>) {
        let Syntax::Application(_, operand) = written else {
            return;
        };
        if crate::phase::is_fact(written) {
            // The value of each relation, where the fact says several.
            let relations = match crate::phase::read::several(written) {
                Some(each) => each.len(),
                None => 1,
            };
            for parts in operand.items.chunks(2).take(relations) {
                if let [_, is] = parts {
                    value(is, found);
                }
            }
        } else if written.applies() == Some("unless") {
            operand.items.iter().for_each(|item| premise(item, found));
        }
    }
    let Syntax::Application(_, operand) = tree else {
        return;
    };
    let read = match tree.word() {
        Some("select" | "effect") => operand.items.as_slice(),
        Some("deduce" | "induce" | crate::syntax::WHILE) => {
            // `{:when #{…}}` and `when: #{…}`.
            let within = match operand.items.first() {
                Some(Syntax::Map(entries)) => entries.as_slice(),
                _ => &[],
            };
            let clauses = within
                .iter()
                .map(|(key, clause)| (key.as_label(), clause))
                .chain(
                    operand
                        .terms
                        .iter()
                        .map(|(key, clause)| (Some(key.as_str()), clause)),
                );
            for (key, clause) in clauses {
                if key == Some("when") {
                    let premises = crate::phase::members(clause).unwrap_or_default();
                    premises.into_iter().for_each(|item| premise(item, found));
                }
            }
            operand.items.get(1..).unwrap_or_default()
        }
        // A display macro's view, `(view/html head premise…)`.
        Some(word) if words.builtin(word).is_some() => operand.items.get(1..).unwrap_or_default(),
        _ => return,
    };
    read.iter().for_each(|item| premise(item, found));
}

/// Whether a revoke by the relation `trigger` finds the effect `rule` is.
fn found_by(rule: &Syntax, trigger: &str) -> bool {
    use crate::phase::primitive::Definition;
    rule.applies() == Some("induce")
        && Definition::read(rule).is_ok_and(|definition| definition.found_by(trigger))
}

/// The relation `rule` revokes effects by, where it is such a revoke.
fn revokes(rule: &Syntax) -> Option<&str> {
    let operand = rule
        .operand()
        .filter(|_| rule.applies() == Some(crate::compile::REVOKED))?;
    operand.items.first()?.as_label()
}

/// Whether `rule`, a primitive tree, writes where it stands, so that
/// written again it writes again: `(assert (x:1 :n/v 1))`, `(retract …)`
/// or an `induce` with no premise. An `induce` with premises is a rule,
/// installed once however often it is written, and a command of the
/// entity its relation and payload derive is one invocation, sent once
/// however often a document sends it. A command of any other entity is a
/// write like the rest: of several to one entity the last is the one
/// that holds, so a repeat of the first is no repeat after another.
fn writes(rule: &Syntax) -> bool {
    use crate::phase::core::Kind;
    use crate::phase::primitive::Definition;
    let Ok(definition) = Definition::read(rule) else {
        return false;
    };
    match definition.kind {
        Kind::Deduce => false,
        Kind::Induce => definition.when.is_empty() && definition.unless.is_empty(),
        Kind::Retract => true,
        Kind::Assert => definition.assert.iter().any(|fact| {
            fact.layer.as_label() != Some(crate::primitive::CHANNEL)
                || !crate::phase::subject::derives(fact)
        }),
    }
}

/// What a document defines and retracts, as its check found it: what
/// [`Analyzer::applied`] puts in force once the document is on a branch.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Landing {
    /// The rules it retracts by their entities.
    retracted: Vec<Entity>,
    /// What it declares.
    pub(crate) declared: crate::phase::claim::Declared,
    /// The shapes it keeps.
    shapes: Vec<crate::view::shape::Shaped>,
    /// The commands a view of it handles.
    handled: Vec<String>,
    /// The definitions of concepts it gives that no rule kept on the
    /// branch carries: a view's, which is kept as a shape.
    definitions: Vec<(Concept, Arc<Defined>)>,
    /// The rules it keeps on the branch and the effects it revokes, in the
    /// order the branch applies them.
    rules: Vec<Ruled>,
    /// How many forms it has.
    pub(crate) forms: usize,
    /// The forms of it refused, which define nothing.
    pub(crate) refused: BTreeSet<usize>,
    /// Of those, the ones the analysis took and that were refused after it.
    pub(crate) uncompiled: BTreeSet<usize>,
}

#[cfg(feature = "repository")]
impl Landing {
    /// The rules it keeps on the branch, by the form each came of.
    pub(crate) fn kept(&self) -> impl Iterator<Item = (usize, &dialog_corpus::Entity)> {
        self.rules
            .iter()
            .filter_map(|ruled| match ruled {
                Ruled::Keeps { at, rules, .. } => Some(rules.iter().map(|rule| (*at, rule))),
                _ => None,
            })
            .flatten()
    }

    /// The effects it keeps on the branch.
    pub(crate) fn effects(&self) -> impl Iterator<Item = &dialog_corpus::Entity> {
        let effects = self.rules.iter().filter_map(|ruled| match ruled {
            Ruled::Keeps { rules, tree, .. } if tree.applies() == Some("induce") => Some(rules),
            _ => None,
        });
        effects.flatten()
    }

    /// The forms of the document that give other than they did in `before`,
    /// what it gave a round earlier: those whose rules, or what they define,
    /// differ, or, where the difference is in what no rule carries, every
    /// form not refused.
    pub(crate) fn restless(&self, before: &Landing) -> BTreeSet<usize> {
        if self == before {
            return BTreeSet::new();
        }
        let taken = || (0..self.forms).filter(|at| !self.refused.contains(at));
        let of = |landing: &Landing, form: usize| -> Vec<Ruled> {
            landing
                .rules
                .iter()
                .filter(|ruled| matches!(ruled, Ruled::Keeps { at, .. } if *at == form))
                .cloned()
                .collect()
        };
        let differing: BTreeSet<usize> = taken()
            .filter(|at| of(self, *at) != of(before, *at))
            .collect();
        match differing.is_empty() {
            true => taken().collect(),
            false => differing,
        }
    }

    /// Every name and attribute a document that reads one may read
    /// otherwise for this.
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.declared
            .names()
            .chain(self.shapes.iter().map(|shaped| shaped.name.as_str()))
            .chain(self.definitions.iter().map(|((name, _), _)| name.as_str()))
    }

    /// The names of the shapes and the definitions no rule carries that this
    /// keeps and `other` does not, or keeps otherwise, and the other way round.
    pub(crate) fn unlike(&self, other: &Landing) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for (one, other) in [(self, other), (other, self)] {
            let shapes = one.shapes.iter().filter(|it| !other.shapes.contains(it));
            names.extend(shapes.map(|shaped| shaped.name.clone()));
            let held = |it: &&(Concept, Arc<Defined>)| !other.definitions.contains(it);
            let definitions = one.definitions.iter().filter(held);
            names.extend(definitions.map(|((name, _), _)| name.clone()));
        }
        let plain = |name: String| {
            name.trim_start_matches(':')
                .trim_end_matches(['!', '*'])
                .to_string()
        };
        names.into_iter().map(plain).collect()
    }

    /// Whether another document reads the same by this as by `other`: they
    /// declare and define the same names, of the same types, by the same
    /// forms, and differ at most in the premises and the entities of the
    /// rules those come to. A form is typed by its own text and by claims,
    /// so the premises of a definition it reads say nothing of its rules nor
    /// of whether it is refused, but in a warning or in the words of a
    /// refusal.
    pub(crate) fn reads_as(&self, other: &Landing) -> bool {
        let Landing {
            retracted,
            declared,
            shapes,
            handled,
            definitions,
            rules,
            forms,
            refused,
            uncompiled,
        } = self;
        retracted == &other.retracted
            && shapes == &other.shapes
            && handled == &other.handled
            && definitions == &other.definitions
            && forms == &other.forms
            && refused == &other.refused
            && uncompiled == &other.uncompiled
            && declared.declares_as(&other.declared)
            && rules.len() == other.rules.len()
            && rules
                .iter()
                .zip(&other.rules)
                .all(|(one, other)| one.reads_as(other))
    }

    /// This, keeping none of the rules `gone`.
    pub(crate) fn without(mut self, gone: &BTreeSet<dialog_corpus::Entity>) -> Self {
        self.rules.retain_mut(|ruled| match ruled {
            Ruled::Keeps { rules, .. } => {
                rules.retain(|rule| !gone.contains(rule));
                !rules.is_empty()
            }
            Ruled::Uncalls(rule) => !gone.contains(rule),
            Ruled::Revokes(_) | Ruled::Supersedes(_) | Ruled::Calls(_) => true,
        });
        self
    }

    /// This, keeping the shapes `shapes`.
    pub(crate) fn shaping(mut self, shapes: Vec<crate::view::shape::Shaped>) -> Self {
        self.shapes = shapes;
        self
    }
}

impl Landing {
    /// Whether it changes nothing a check of another document reads: the
    /// document only writes facts and asks.
    fn defines_nothing(&self) -> bool {
        let Landing {
            retracted,
            declared,
            shapes,
            handled,
            definitions,
            rules,
            // What the document looks like, not what it puts in force.
            forms: _,
            refused: _,
            uncompiled: _,
        } = self;
        retracted.is_empty()
            && declared.is_generated()
            && shapes.is_empty()
            && handled.is_empty()
            && definitions.is_empty()
            && rules.is_empty()
    }
}

/// What an [`Analyzer`] had in force at a moment, by a number no other
/// state of any analyzer of this process has. Never a count: two copies of
/// one analyzer told different documents would count alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Edition(u64);

impl Edition {
    /// An edition nothing else has.
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Edition(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// One thing a document does to the rules kept on a branch.
#[derive(Clone, Debug)]
enum Ruled {
    /// It keeps the rules `rules`, of the analyzed tree `tree`, with the
    /// definitions of concepts the tree carries, and what it derives into.
    Keeps {
        /// The form of the document they came of.
        at: usize,
        rules: Vec<dialog_corpus::Entity>,
        tree: Arc<Syntax>,
        definitions: Vec<(Concept, Arc<Defined>)>,
        derivations: Vec<Derivation>,
        /// The core forms of the form it is of, as its author wrote them.
        cores: Vec<Arc<crate::phase::Core>>,
    },
    /// It revokes what the step does, of the effects kept by then.
    Revokes(crate::Step),
    /// It defines a shape again, in place of the one stored as this rule.
    Supersedes(dialog_corpus::Entity),
    /// It gives a definition a name.
    Calls(crate::Meta),
    /// It retracts a rule by its entity, and what the rule was called.
    Uncalls(dialog_corpus::Entity),
}

impl Ruled {
    /// Whether what it keeps is of one of the names `read`, or it says of no
    /// name what it does.
    fn is_read(&self, read: Option<&Wanted>) -> bool {
        let Ruled::Keeps {
            definitions,
            derivations,
            ..
        } = self
        else {
            return true;
        };
        let mut defined = definitions.iter().map(|(concept, _)| concept);
        let mut derived = derivations.iter();
        (definitions.is_empty() && derivations.is_empty())
            || defined.any(|(name, the)| reads(read, name, the))
            || derived.any(|of| reads(read, &of.name, &of.attribute))
    }
}

#[cfg(feature = "repository")]
impl Ruled {
    /// Whether this gives another document what `other` does
    /// ([`Landing::reads_as`]).
    fn reads_as(&self, other: &Self) -> bool {
        let (
            Ruled::Keeps {
                at,
                definitions,
                derivations,
                ..
            },
            Ruled::Keeps {
                at: other_at,
                definitions: other_definitions,
                derivations: other_derivations,
                ..
            },
        ) = (self, other)
        else {
            return self == other;
        };
        let mut defined = definitions.iter().zip(other_definitions);
        let mut derived = derivations.iter().zip(other_derivations);
        at == other_at
            && definitions.len() == other_definitions.len()
            && derivations.len() == other_derivations.len()
            && defined.all(|((concept, one), (other_concept, other))| {
                concept == other_concept && one.head == other.head && one.value == other.value
            })
            && derived
                .all(|(one, other)| one.attribute == other.attribute && one.name == other.name)
    }
}

impl PartialEq for Ruled {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Ruled::Keeps {
                    at,
                    rules,
                    tree,
                    definitions,
                    derivations,
                    cores,
                },
                Ruled::Keeps {
                    at: other_at,
                    rules: other_rules,
                    tree: other_tree,
                    definitions: other_definitions,
                    derivations: other_derivations,
                    cores: other_cores,
                },
            ) => {
                at == other_at
                    && rules == other_rules
                    && tree == other_tree
                    && definitions == other_definitions
                    && derivations == other_derivations
                    && cores == other_cores
            }
            // A step is compared by what it says.
            (Ruled::Revokes(step), Ruled::Revokes(other)) => {
                format!("{step:?}") == format!("{other:?}")
            }
            _ => false,
        }
    }
}

/// The second phase, with the definitions in force: those of the
/// documents a host said are on its branch ([`applied`](Self::applied)).
/// A check reads them and changes none.
#[derive(Clone, Debug)]
pub struct Analyzer {
    state: State,
    /// The rules whose value is structured, by their relation: what a
    /// select of one is kept by.
    shapes: std::collections::BTreeMap<String, crate::view::shape::Shaped>,
    /// The analyzed trees of the rules this analyzer kept on a branch,
    /// beside the entities of the rules each was installed as, which read
    /// what is stored of each relation they name: a relation one of them
    /// reads or writes is never kept as a shape after, which stores
    /// nothing, until those rules are retracted.
    stored: Vec<(Vec<dialog_corpus::Entity>, Arc<Syntax>)>,
    /// What each definition kept was called, `@name`, by its entity.
    names: BTreeMap<dialog_corpus::Entity, BTreeSet<String>>,
    /// The definitions of concepts held to tell what a read of each binds
    /// ([`crate::phase::Relations::defined`]), beside the entities of the
    /// rules each was installed as: one every rule of which is retracted
    /// is held no more.
    definitions: Vec<(Vec<dialog_corpus::Entity>, Concept, Arc<Defined>)>,
    /// What each rule kept of a concept or a view derives into and reads,
    /// beside the entities it was installed as: what a refusal of a write
    /// of the concept names ([`settle_derived`](Self::settle_derived)).
    derivations: Vec<(Vec<Entity>, Derivation)>,
    /// The core forms each rule kept is of, as its author wrote them, beside
    /// the entities it was installed as: the stored form shows a type the
    /// check gave a variable as one written
    /// ([`misfitted`](Self::misfitted)).
    cores: Vec<(Vec<Entity>, Vec<Arc<crate::phase::Core>>)>,
    /// The definitions the document last analyzed let go, each with the
    /// rule whose retraction did ([`silenced`](Self::silenced)).
    lost: Vec<(Entity, Concept, Arc<Defined>)>,
    /// The relations and the rules kept as the document last analyzed found
    /// them, where it retracts a rule: what a rule kept concluded before
    /// ([`misfitted`](Self::misfitted)).
    before: Option<Arc<Before>>,
    /// Whether a definition was let go since what reads bind was last
    /// found ([`settle_derived`](Self::settle_derived)).
    undefined: bool,
    /// The attributes a rule the document being applied retracted derived
    /// into, settled once its rules are all kept
    /// ([`settle_derived`](Self::settle_derived)).
    unrooted: Vec<String>,
    /// The commands the host serves, by attribute: a send of one is read,
    /// by the host, though no rule reads it ([`serving`](Self::serving)).
    served: std::collections::BTreeSet<String>,
    /// What the document being checked does to the rules kept, so far:
    /// empty but in a check's own copy.
    ruled: Vec<Ruled>,
    /// Where the document being checked is on the branch already
    /// ([`landed`](Self::landed)), its forms set aside, with what was said
    /// of each.
    aside: Option<BTreeMap<usize, Vec<Diagnostic>>>,
    /// The rules the document being checked retracts by their entities,
    /// each with the form that does: empty but in a check's own copy.
    retracted: Vec<(usize, Entity)>,
    /// What is in force now: another once a document that defines or
    /// retracts something has landed ([`is_current`](Self::is_current)).
    edition: Edition,
    /// The claims in force that no commit has stored yet
    /// ([`applied_unsaved`](Self::applied_unsaved)).
    #[cfg(feature = "repository")]
    owed: crate::claimed::Owed,
}

impl Analyzer {
    pub(crate) fn relations(&self) -> &crate::phase::Relations {
        &self.state.relations
    }

    /// The relations, to supply claims to
    /// ([`crate::phase::Relations::supply`]).
    #[cfg(feature = "repository")]
    pub(crate) fn relations_mut(&mut self) -> &mut crate::phase::Relations {
        &mut self.state.relations
    }

    pub(crate) fn document_claims(&self) -> &[(usize, crate::phase::Claim)] {
        &self.state.document_claims
    }

    /// `text` with each derived attribute's relation this analyzer made
    /// written as the name it is written by, `list/count-open`, in place
    /// of the hash that names it: for what is shown of the trees compiled
    /// for Dialog-DB, [`crate::Checked::analyzed`]. Refusals from `check`
    /// and answers are written so already.
    pub fn spelled(&self, text: &str) -> String {
        crate::syntax::told(text)
    }

    /// An analyzer that knows the core forms, and reads views under no
    /// renderer's policy: a `ui` view is refused as
    /// [`Error::Unchecked`] until it is given one with
    /// [`with_policies`](Self::with_policies).
    pub fn new() -> Result<Self, Error> {
        Ok(Analyzer {
            state: State::default(),
            shapes: std::collections::BTreeMap::new(),
            stored: Vec::new(),
            names: BTreeMap::new(),
            definitions: Vec::new(),
            derivations: Vec::new(),
            cores: Vec::new(),
            lost: Vec::new(),
            before: None,
            undefined: false,
            unrooted: Vec::new(),
            served: std::collections::BTreeSet::new(),
            ruled: Vec::new(),
            aside: None,
            #[cfg(feature = "repository")]
            owed: Default::default(),
            retracted: Vec::new(),
            edition: Edition::next(),
        })
    }

    pub(crate) fn edition(&self) -> Edition {
        self.edition
    }

    /// Whether `checked` was checked by what is in force now: nothing that
    /// defines or retracts has landed since ([`applied`](Self::applied)).
    ///
    /// Where it is false, `apply` and `stage` refuse the document as
    /// `ApplyError::Stale`, and it has to be checked again. What landed
    /// meanwhile may be what the document is refused with: two documents
    /// checked by the same definitions are each accepted, and where one
    /// keeps a relation as a shape that a rule of the other reads as stored,
    /// the one applied second would leave a rule that answers nothing. A
    /// document that only writes facts and asks makes no other out of date.
    /// A macro, a policy or a command the host gives the analyzer does.
    ///
    /// ```no_run
    /// # use dialog_notation::{Analyzer, check};
    /// # async fn current<E: dialog_notation::live::Reader>(
    /// #     branch: &dialog_repository::Branch,
    /// #     env: &E,
    /// # ) -> Result<(), dialog_notation::Error> {
    /// let mut analyzer = Analyzer::new()?;
    /// let title = "(claim :todo/title :the app.todo/title :as text)";
    /// let one = check(&analyzer, branch, title, env).await?;
    /// let done = "(claim :todo/done :the app.todo/done :as boolean)";
    /// let other = check(&analyzer, branch, done, env).await?;
    /// analyzer.applied(&one);
    /// assert!(!analyzer.is_current(&other));
    /// # Ok(())
    /// # }
    /// ```
    pub fn is_current(&self, checked: &crate::Checked) -> bool {
        checked.edition == self.edition
    }

    /// A copy of this that knows `claims` too, for one check. They are in
    /// force before the document is, so they are none of what it defines.
    #[cfg(feature = "repository")]
    pub(crate) fn beside(&self, claims: impl IntoIterator<Item = crate::phase::Claim>) -> Self {
        let mut beside = self.clone();
        for claim in claims {
            beside.state.relations.declare(claim);
        }
        beside
    }

    /// Whether this is an analyzer of the rules that rules about syntax are
    /// lowered to ([`Analyzer::for_lowered`]).
    #[cfg(feature = "repository")]
    pub(crate) fn is_for_lowered(&self) -> bool {
        self.state.words.is_lowered()
    }

    /// An analyzer of the rules that rules about syntax are lowered to
    /// ([`crate::phase::Words::for_lowered`]).
    #[cfg(feature = "repository")]
    pub(crate) fn for_lowered() -> Result<Self, Error> {
        let mut analyzer = Analyzer::new()?;
        analyzer.state.words = analyzer.state.words.for_lowered();
        Ok(analyzer)
    }

    /// This analyzer, for a host that serves the commands `attributes`
    /// name, each by the attribute its claim stores it under,
    /// `xyz.counter/reset`: the host reads a send of one, so the check
    /// says "no rule reads this command" ([`crate::Diagnostic::unread`])
    /// only of a send neither a rule nor the host reads. A command it
    /// does not name, one declared under another attribute or misspelled
    /// in its claim, is said so still.
    pub fn serving<I, S>(mut self, attributes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.edition = Edition::next();
        self.served.extend(
            attributes
                .into_iter()
                .map(|attribute| attribute.into().trim_start_matches(':').to_string()),
        );
        self
    }

    /// Whether the host serves the command stored under `attribute`
    /// ([`serving`](Self::serving)).
    pub(crate) fn serves(&self, attribute: &str) -> bool {
        self.served.contains(attribute)
    }

    /// This analyzer, reading a view's template under `policies`: each
    /// display's renderer's. For HTML, `dialog_html::policies()`.
    pub fn with_policies(mut self, policies: crate::view::policy::Policies) -> Self {
        self.state.policies = policies;
        self.edition = Edition::next();
        self
    }

    /// This analyzer, expanding the forms of `expander`'s word by it: a
    /// display macro a host supplies, `view/tui`, beside the `view/html`
    /// every analyzer knows ([`crate::phase::Macro`]). A form of that
    /// word is checked by it and expanded to what it gives, a `concept`
    /// for a display macro; nothing after expansion asks which macro it
    /// was.
    ///
    /// A macro for a word of Dialog's own, or one a built-in
    /// macro already registered expands, `view/html`, is
    /// refused, [`Error::Builtin`], and nothing is registered: it would
    /// take every form of the word from the other, or silently replace
    /// the macro ([`crate::phase::Words::with_macro`]).
    pub fn with_macro(
        mut self,
        expander: impl crate::phase::Macro + 'static,
    ) -> Result<Self, Error> {
        self.state.words = self.state.words.clone().with_macro(expander)?;
        self.edition = Edition::next();
        Ok(self)
    }

    /// The rules it expands forms by, the built-in macros among them.
    #[cfg(feature = "repository")]
    pub(crate) fn words(&self) -> &crate::phase::Words {
        &self.state.words
    }

    /// The policies it reads views under.
    pub(crate) fn policies(&self) -> &crate::view::policy::Policies {
        &self.state.policies
    }

    /// The rules whose value is structured, by their relation.
    pub(crate) fn shapes(&self) -> &std::collections::BTreeMap<String, crate::view::shape::Shaped> {
        &self.shapes
    }

    /// Keep `shaped`, so that a select of its relation is kept by it.
    pub(crate) fn keep_shape(&mut self, shaped: &crate::view::shape::Shaped) {
        self.shapes.insert(shaped.name.clone(), shaped.clone());
    }

    /// What each fold a premise reads in an aggregator's place is answered
    /// as by a select reporting it ([`crate::phase::Relations::folded`]).
    pub(crate) fn folded(&self) -> &std::collections::BTreeMap<String, (String, String)> {
        self.state.relations.folded()
    }

    /// Keep `tree`, the analyzed tree of a rule kept on a branch as the
    /// rules `rules`, of the tree `origin` of the document last
    /// analyzed: the definitions of the concepts that tree derives are tied
    /// to those rules ([`unrule`](Self::unrule)), and no other of a form
    /// that stands for several.
    pub(crate) fn keep_stored(
        &mut self,
        origin: usize,
        tree: &crate::syntax::Syntax,
        rules: Vec<dialog_corpus::Entity>,
    ) {
        let derives = deduced(tree);
        let relations = &self.state.relations;
        let definitions = relations
            .fresh_definitions()
            .iter()
            .filter(|(at, concept, _)| *at == origin && derives.contains(&concept.1))
            .map(|(_, concept, definition)| (concept.clone(), definition.clone()))
            .collect();
        let derivations = relations
            .fresh_derived()
            .iter()
            .filter(|(at, derivation)| *at == origin && derives.contains(&derivation.attribute))
            .map(|(_, derivation)| derivation.clone())
            .collect();
        let kept = Ruled::Keeps {
            at: origin,
            rules,
            tree: Arc::new(tree.clone()),
            definitions,
            derivations,
            cores: self.state.cores.get(&origin).cloned().unwrap_or_default(),
        };
        self.rule(&kept);
        self.ruled.push(kept);
    }

    /// Do to the rules kept what `ruled` does.
    fn rule(&mut self, ruled: &Ruled) {
        self.rule_beside(ruled, None);
    }

    /// The rules each thing kept is kept of.
    fn kept_of(&self) -> BTreeSet<Vec<Entity>> {
        let stored = self.stored.iter().map(|(rules, _)| rules);
        let definitions = self.definitions.iter().map(|(rules, _, _)| rules);
        let derivations = self.derivations.iter().map(|(rules, _)| rules);
        let kept = stored.chain(definitions).chain(derivations);
        kept.cloned().collect()
    }

    /// [`rule`](Self::rule), where all that is kept is of one of `kept_of`,
    /// where that is known: what `ruled` keeps is beside it from here on.
    fn rule_beside(&mut self, ruled: &Ruled, kept_of: Option<&mut BTreeSet<Vec<Entity>>>) {
        let (rules, tree, definitions, derivations, cores) = match ruled {
            Ruled::Keeps {
                rules,
                tree,
                definitions,
                derivations,
                cores,
                ..
            } => (rules, tree, definitions, derivations, cores),
            Ruled::Revokes(step) => {
                for rule in self.revoking(step) {
                    self.unrule(&rule);
                }
                return;
            }
            Ruled::Supersedes(rule) => {
                self.unrule(rule);
                self.names.remove(rule);
                return;
            }
            Ruled::Calls(said) => {
                if let Some(name) = crate::relate::called(&said.is) {
                    let names = self.names.entry(said.of.clone()).or_default();
                    names.insert(name);
                }
                return;
            }
            Ruled::Uncalls(rule) => {
                self.names.remove(rule);
                return;
            }
        };
        // Each is kept once, and only what is kept of the same rules may be
        // it already.
        let first = kept_of.is_some_and(|kept| kept.insert(rules.clone()));
        let from = |held: usize| if first { held } else { 0 };
        let before = from(self.definitions.len());
        for (concept, definition) in definitions {
            self.state.relations.hold(concept, definition);
            let kept = (rules.clone(), concept.clone(), definition.clone());
            if !self.definitions[before..].contains(&kept) {
                self.definitions.push(kept);
            }
        }
        let before = from(self.derivations.len());
        for derivation in derivations {
            self.state.relations.derive(derivation);
            let kept = (rules.clone(), derivation.clone());
            if !self.derivations[before..].contains(&kept) {
                self.derivations.push(kept);
            }
        }
        if first || !self.cores.iter().any(|(kept, _)| kept == rules) {
            self.cores.push((rules.clone(), cores.clone()));
        }
        let kept = (rules.clone(), tree.clone());
        if first || !self.stored.contains(&kept) {
            self.stored.push(kept);
        }
    }

    /// Take the name `step` revokes where it is a revoke, and retract the
    /// rules it leaves without one, in a check's own copy. One the document defines again after it, as `standing` says,
    /// stands. A rule retracted by its entity is taken before the document
    /// is read ([`retract_first`](Self::retract_first)).
    pub(crate) fn revoke(
        &mut self,
        step: &crate::Step,
        standing: impl Fn(&dialog_corpus::Entity) -> bool,
    ) {
        // Whether a rule of a document already on the branch still stands
        // is the branch's to say, not the text's.
        if self.aside.is_some() || !matches!(step, crate::Step::Revoke { .. }) {
            return;
        }
        for rule in self.revoking(step) {
            if !standing(&rule) {
                self.unrule(&rule);
            }
        }
        self.ruled.push(Ruled::Revokes(step.clone()));
    }

    /// What the document this copy checked defines and retracts, the
    /// trees `refused` left out. `before` is what was in force as it was
    /// read, once the rules it retracts were taken
    /// ([`retract_first`](Self::retract_first)): a concept it retracts and
    /// defines again as it was is declared by it.
    pub(crate) fn landing(
        self,
        before: &Analyzer,
        forms: usize,
        refused: &BTreeSet<usize>,
    ) -> Landing {
        let relations = &self.state.relations;
        // A form may stand for several rules, and one kept carries the
        // definitions of what it derives alone.
        let carried = |concept: &Concept, definition: &Arc<Defined>| {
            self.ruled.iter().any(|ruled| {
                matches!(ruled, Ruled::Keeps { definitions, .. }
                    if definitions.iter().any(|(name, held)| name == concept && held == definition))
            })
        };
        Landing {
            retracted: self
                .retracted
                .iter()
                .filter(|(at, _)| !refused.contains(at))
                .map(|(_, rule)| rule.clone())
                .collect(),
            shapes: self
                .shapes
                .iter()
                .filter(|(name, shaped)| before.shapes.get(*name) != Some(shaped))
                .map(|(_, shaped)| shaped.clone())
                .collect(),
            handled: self
                .state
                .handled
                .iter()
                .filter(|sent| self.aside.is_some() || !before.state.handled.contains(*sent))
                .cloned()
                .collect(),
            definitions: relations
                .fresh_definitions()
                .iter()
                .filter(|(at, concept, definition)| {
                    !refused.contains(at) && !carried(concept, definition)
                })
                .map(|(_, concept, definition)| (concept.clone(), definition.clone()))
                .collect(),
            forms,
            refused: refused.clone(),
            uncompiled: BTreeSet::new(),
            rules: self.ruled,
            declared: self
                .state
                .relations
                .declared_since(&before.state.relations, refused),
        }
    }

    /// Put in force what `checked`, a document now on the branch, defines
    /// and retracts. A check changes nothing of the analyzer it is given:
    /// until a host says a document landed, a later one that uses what it
    /// defines is refused, as it would fail on the branch.
    ///
    /// `apply` calls it. Call it after committing what `stage` staged. Of
    /// documents a branch holds already, opened again or come with a pull,
    /// [`landed()`](crate::landed()) tells instead: nothing here reads the
    /// branch, so what is said to be on it must be. A document with a refusal
    /// in it, checked whole, defines nothing, and of one checked form by form
    /// the forms refused define nothing.
    ///
    /// Tell it of documents in the order they landed. Told of a retraction
    /// before the definition it retracts, it would hold the definition in
    /// force, and the branch would not.
    ///
    /// It cannot fail, and adds to what is in force, whatever has landed
    /// since the check: the document is on the branch, so it is too late to
    /// refuse it, which `apply` and `stage` do before.
    /// Documents checked apart, by two hosts of one branch, are both in
    /// force once it is told of both. Where both define one concept, both
    /// definitions stand, as both rules do on the branch, and it is read as
    /// one defined twice in one document is. Where each claims one name for
    /// another attribute, a use both claims fit is refused as ambiguous. Of
    /// a relation's shape the one landed last stands, as a document checked
    /// after another replaces it.
    ///
    /// ```no_run
    /// # use dialog_notation::{Analyzer, check, stage};
    /// # async fn submit<E: dialog_notation::apply::Writer>(
    /// #     analyzer: &mut Analyzer,
    /// #     branch: &dialog_repository::Branch,
    /// #     env: &E,
    /// #     document: &str,
    /// # ) -> anyhow::Result<()> {
    /// let checked = check(analyzer, branch, document, env).await?;
    /// let (transaction, _) = stage(branch.transaction(), analyzer, &checked, env).await?;
    /// transaction.commit().publish().perform(env).await?;
    /// analyzer.applied(&checked);
    /// # Ok(())
    /// # }
    /// ```
    pub fn applied(&mut self, checked: &crate::Checked) {
        // First, as the check took them before it read the document: what
        // it declares, it declares beside what is left.
        for rule in &checked.landing.retracted {
            self.unrule(rule);
        }
        self.settle_derived();
        self.put(&checked.landing);
        self.settle_derived();
        // What a check warns of is what its own document let go.
        self.lost.clear();
        #[cfg(feature = "repository")]
        {
            self.owed.settle(checked);
            self.owed.forget(|claim| {
                let taken =
                    |step: &crate::Step| matches!(step, crate::Step::Unrule(of) if of == claim);
                checked.steps().iter().any(taken)
            });
        }
    }

    /// Put `checked` in force as [`applied`](Self::applied) does, though its
    /// commit failed: for a document whose claims are all it writes
    /// ([`Checked::only_claims`](crate::Checked::only_claims)), where the
    /// commit could not read what a remote holds
    /// ([`CommitError::unfetched`](dialog_repository::CommitError::unfetched)).
    ///
    /// Its claims hold for this analyzer and are on no branch. What
    /// [`stage`](crate::stage) stages next that writes anything takes them
    /// along, and [`saved`](Self::saved) is told of it. An analyzer dropped
    /// before that takes them with it: evaluate the document again.
    ///
    /// [`apply`](crate::apply()) does this itself.
    #[cfg(feature = "repository")]
    pub fn applied_unsaved(&mut self, checked: &crate::Checked) {
        self.applied(checked);
        self.owed.owe(checked);
    }

    /// The claims a commit landed of a document staged with `report` are
    /// owed no more ([`applied_unsaved`](Self::applied_unsaved)).
    #[cfg(feature = "repository")]
    pub fn saved(&mut self, report: &crate::DocumentReport) {
        self.owed
            .forget(|claim| report.saved.iter().any(|saved| saved.this == *claim));
    }

    /// What no commit has stored yet.
    #[cfg(feature = "repository")]
    pub(crate) fn owed(&self) -> &crate::claimed::Owed {
        &self.owed
    }

    /// A copy of this analyzer to check a document already on the branch
    /// by, its forms `aside` left out as set aside with what was said of
    /// each ([`crate::landed()`]).
    #[cfg(feature = "repository")]
    pub(crate) fn landed(&self, aside: BTreeMap<usize, Vec<Diagnostic>>) -> Self {
        let mut reading = self.clone();
        reading.state.relations.landed();
        reading.aside = Some(aside);
        reading
    }

    /// Whether what this checks is a document already on the branch
    /// ([`landed`](Self::landed)).
    pub(crate) fn reads_landed(&self) -> bool {
        self.aside.is_some()
    }

    /// Have none of the claims `hidden` in force
    /// ([`Relations::hide`](crate::phase::claim::Relations::hide)).
    #[cfg(feature = "repository")]
    pub(crate) fn hide(&mut self, hidden: &BTreeSet<(String, String)>) {
        self.state.relations.hide(hidden);
    }

    /// Whether a view keeps handlers that send the command stored under
    /// `attribute`, or a rule kept reads it.
    #[cfg(feature = "repository")]
    pub(crate) fn reads_command(&self, attribute: &str) -> bool {
        self.state.handled.contains(attribute) || self.kept_reading(attribute)
    }

    /// Put in force what several documents define, `landings` in the order
    /// they were told, each with its text. Views go in that order, as the
    /// later of a name stands; the rest in the order of the texts, so that it
    /// comes to one state however they were told.
    ///
    /// Of what the documents declare and define, only what one of the names
    /// `read` is, or is kept under, where those are given.
    #[cfg(feature = "repository")]
    pub(crate) fn put_all(&mut self, landings: &[(&str, &Landing)], read: Option<&Wanted>) {
        for (_, landing) in landings {
            self.put_views(landing);
        }
        let mut sorted = landings.to_vec();
        sorted.sort_by_key(|(text, _)| *text);
        self.put_rules(sorted.into_iter().map(|(_, landing)| landing), read);
        self.settle_derived();
    }

    /// Put `landing` in force, for [`settle_derived`](Self::settle_derived)
    /// to settle.
    pub(crate) fn put(&mut self, landing: &Landing) {
        self.put_views(landing);
        self.put_rules([landing], None);
    }

    /// Put the views of `landing` in force.
    fn put_views(&mut self, landing: &Landing) {
        if !landing.defines_nothing() {
            self.edition = Edition::next();
        }
        for shaped in &landing.shapes {
            self.keep_shape(shaped);
        }
        self.state.handled.extend(landing.handled.iter().cloned());
    }

    /// Put what each of `landings` declares, defines and keeps in force, one
    /// after another. What each brings is looked for among what is there by
    /// what tells it apart, as there may be as many as a branch has authors.
    /// Only of the names `read`, where those are given
    /// ([`put_all`](Self::put_all)).
    fn put_rules<'a>(
        &mut self,
        landings: impl IntoIterator<Item = &'a Landing>,
        read: Option<&Wanted>,
    ) {
        let is_read = |(name, the): &Concept| reads(read, name, the);
        let mut told = Told::default();
        let mut kept_of = self.kept_of();
        let mut defined: BTreeSet<&Concept> = BTreeSet::new();
        for landing in landings {
            self.state
                .relations
                .admit(&landing.declared, &mut told, read);
            let definitions = landing.definitions.iter();
            let definitions = definitions.filter(|(concept, _)| is_read(concept));
            for (concept, definition) in definitions.clone() {
                self.state.relations.hold(concept, definition);
            }
            let rules = landing.rules.iter().filter(|ruled| ruled.is_read(read));
            for ruled in rules.clone() {
                self.rule_beside(ruled, Some(&mut kept_of));
            }
            let kept = rules.filter_map(|ruled| match ruled {
                Ruled::Keeps { definitions, .. } => Some(definitions),
                _ => None,
            });
            let concepts = kept.flatten().chain(definitions);
            defined.extend(concepts.map(|(concept, _)| concept));
            // What a read of a concept binds is found from every definition
            // held, so it is found again wherever one came or went.
            self.undefined |= !landing.declared.claims_nothing()
                || !landing.definitions.is_empty()
                || !landing.rules.is_empty();
        }
        // The shape a concept had as a document was checked says nothing of a
        // definition that came or went since.
        for concept in defined {
            self.state.relations.reshape(concept);
        }
    }

    /// Keep the name `said` gives a definition, one it goes by beside any
    /// other: what a revoke finds an effect by
    /// ([`retracting`](Self::retracting)), in a check's own copy. Anything
    /// else said is not kept.
    pub(crate) fn keep_name(&mut self, said: &crate::Meta) {
        if said.the.as_str() == dialog_corpus::tree::META_NAME {
            let called = Ruled::Calls(said.clone());
            self.rule(&called);
            self.ruled.push(called);
        }
    }

    /// Keep the name `said` gives an effect on the branch, as
    /// [`keep_name`](Self::keep_name) keeps one a document says.
    #[cfg(feature = "repository")]
    pub(crate) fn call(&mut self, said: crate::Meta) {
        self.rule(&Ruled::Calls(said));
    }

    /// Forget `rule`, which a shape was stored as and the document defines
    /// again. In a check's own copy.
    pub(crate) fn supersede(&mut self, rule: &dialog_corpus::Entity) {
        let superseded = Ruled::Supersedes(rule.clone());
        self.rule(&superseded);
        self.ruled.push(superseded);
    }

    /// Forget what `rule` was called: it was retracted, and every name
    /// said of it with it, whether or not a later form defines it again. In
    /// a check's own copy.
    pub(crate) fn unname(&mut self, rule: &dialog_corpus::Entity) {
        let uncalled = Ruled::Uncalls(rule.clone());
        self.rule(&uncalled);
        self.ruled.push(uncalled);
    }

    /// Forget the name the revoke `step` takes, every name where it takes
    /// all, of the effects kept that it finds, and answer those it leaves
    /// without one: they go with their last name. No other step revokes.
    fn revoking(&mut self, step: &crate::Step) -> Vec<dialog_corpus::Entity> {
        let crate::Step::Revoke { name, .. } = step else {
            return Vec::new();
        };
        let mut gone = self.retracting(step);
        gone.retain(|rule| {
            if let (Some(name), Some(names)) = (name, self.names.get_mut(rule)) {
                names.remove(name);
                if !names.is_empty() {
                    return false;
                }
            }
            self.names.remove(rule);
            true
        });
        gone
    }

    /// What to warn of each concept a tree of the document last analyzed
    /// defines beside a definition whose value has other members, by the
    /// tree: both answer, and of a concept that holds one value a subject
    /// one record is elected whole. Each definition of the document is
    /// warned of, whichever is written first, once its rules are kept
    /// ([`keep_stored`](Self::keep_stored)).
    pub(crate) fn unlike(&self) -> Vec<(usize, String)> {
        use crate::phase::claim::refines;
        let mut said = Vec::new();
        for (at, concept, definition) in self.state.relations.fresh_definitions() {
            let held = |other: &Defined| {
                self.definitions
                    .iter()
                    .any(|(_, name, held)| name == concept && **held == *other)
            };
            if !held(definition) {
                continue;
            }
            let mut others: BTreeSet<String> = BTreeSet::new();
            for (rules, name, other) in &self.definitions {
                if name != concept
                    || other == definition
                    || (refines(&other.value, &definition.value)
                        && refines(&definition.value, &other.value))
                {
                    continue;
                }
                let retract: BTreeSet<String> = rules
                    .iter()
                    .map(|rule| format!("(retract {rule})"))
                    .collect();
                let retract: Vec<String> = retract.into_iter().collect();
                others.insert(format!(
                    "{}, retracted by `{}`",
                    other.head,
                    retract.join(" ")
                ));
            }
            if others.is_empty() {
                continue;
            }
            let others: Vec<String> = others.into_iter().collect();
            said.push((
                *at,
                format!(
                    "{} gives :{} other members than {}: every definition answers, so where this \
                     one is meant to take the other's place, retract the other",
                    definition.head,
                    concept.0,
                    others.join(", and ")
                ),
            ));
        }
        said
    }

    /// The rules kept on a branch through this analyzer that `step`, a
    /// revoke, takes: each an `induce` kept that its relation finds, that was
    /// called its name ([`keep_name`](Self::keep_name)), or any it
    /// finds for `@name _`. A revoke of a rule this
    /// analyzer never saw finds it where the document is applied
    /// (`crate::apply`). Any other step retracts none.
    fn retracting(&self, step: &crate::Step) -> Vec<dialog_corpus::Entity> {
        use crate::phase::primitive::Definition;
        match step {
            crate::Step::Revoke { trigger, name } => self
                .stored
                .iter()
                .filter(|(_, tree)| {
                    Definition::read(tree).is_ok_and(|definition| definition.found_by(trigger))
                })
                .flat_map(|(rules, _)| rules.iter())
                .filter(|rule| {
                    name.as_deref().is_none_or(|name| {
                        self.names
                            .get(rule)
                            .is_some_and(|names| names.contains(name))
                    })
                })
                .cloned()
                .collect(),
            _ => Vec::new(),
        }
    }

    /// Forget the claim stored as `claim`, which the form `at` of the
    /// document last analyzed retracts, unless a later form of it claims
    /// it again.
    pub(crate) fn unclaim(&mut self, claim: &dialog_corpus::Entity, at: usize) {
        let entity = claim.to_string();
        let again = self
            .state
            .document_claims
            .iter()
            .any(|(of, claim)| *of > at && claim.refers() == entity);
        if crate::claimed::is_claim(claim) && !again {
            self.state.relations.unclaim(&entity);
        }
    }

    /// Forget the rule kept on a branch that was installed as `rule`, now
    /// retracted: it reads nothing stored any more, and an attribute no
    /// kept deduction derives into, once the document is settled
    /// ([`settle_derived`](Self::settle_derived)), is written as a plain
    /// claim's again. Any kept deduction into it keeps it refused, a plain
    /// `deduce` as much as a concept's.
    pub(crate) fn unrule(&mut self, rule: &dialog_corpus::Entity) {
        let (gone, stored): (Vec<_>, Vec<_>) = std::mem::take(&mut self.stored)
            .into_iter()
            .partition(|(rules, _)| rules.contains(rule));
        self.stored = stored;
        self.shapes
            .retain(|_, shaped| shaped.rule().is_none_or(|own| own.this() != *rule));
        // An attribute it derived into is settled once the document's
        // rules are all kept ([`settle_derived`](Self::settle_derived)):
        // a later form may define the concept again.
        for attribute in gone.iter().flat_map(|(_, tree)| deduced(tree)) {
            if !self.unrooted.contains(&attribute) {
                self.unrooted.push(attribute);
            }
        }
        let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut self.definitions)
            .into_iter()
            .partition(|(rules, _, _)| rules.contains(rule));
        self.definitions = kept;
        self.derivations.retain(|(rules, _)| !rules.contains(rule));
        self.cores.retain(|(rules, _)| !rules.contains(rule));
        for (_, concept, definition) in gone {
            if self.undefine(&concept, &definition) {
                self.lost.push((rule.clone(), concept, definition));
            }
        }
    }

    /// Read the next document as if its forms `passed` were not written:
    /// the definitions a later form of it retracts.
    pub(crate) fn pass_over(&mut self, passed: BTreeSet<usize>) {
        self.state.passing = passed;
    }

    /// Take the rules a document of `trees` retracts by their entities,
    /// `(retract rule:…)`, before it is read: every use in it is held to the
    /// definitions that stand at its end, wherever it is written, so a
    /// concept left with none is no relation in it, unless it claims or
    /// defines the name anew.
    ///
    /// A form in `passed` retracts nothing.
    pub(crate) fn retract_first(
        &mut self,
        trees: &[crate::syntax::Syntax],
        passed: &BTreeSet<usize>,
    ) {
        self.lost.clear();
        // Whether a rule of a document already on the branch still stands
        // is the branch's to say, not the text's.
        self.before = None;
        if self.aside.is_some() {
            return;
        }
        self.before = trees
            .iter()
            .any(|tree| matches!(tree.applies(), Some("retract" | "revoke")))
            .then(|| {
                Arc::new(Before {
                    relations: self.state.relations.clone(),
                    rules: self.stored.iter().map(|(rules, _)| rules.clone()).collect(),
                })
            });
        for (at, tree) in trees
            .iter()
            .enumerate()
            .filter(|(at, tree)| !passed.contains(at) && tree.applies() == Some("retract"))
        {
            if let Some([crate::syntax::Syntax::Constant(Value::Entity(rule))]) =
                tree.operand().map(|operand| operand.items.as_slice())
            {
                self.unrule(rule);
                self.retracted.push((at, rule.clone()));
            }
        }
        self.settle_derived();
    }

    /// Whether a rule was retracted as the document was read.
    pub(crate) fn retracts(&self) -> bool {
        !self.retracted.is_empty()
    }

    /// What to warn of each rule kept that reads what only a definition the
    /// document last analyzed retracted gave, by the rule retracted: of a
    /// concept no definition is left of, or a member none left has.
    pub(crate) fn silenced(&self) -> Vec<(Entity, String)> {
        let mut said = BTreeSet::new();
        for (rule, (name, attribute), lost) in &self.lost {
            let held: Vec<&Defined> = self
                .definitions
                .iter()
                .filter(|(_, (_, other), _)| other == attribute)
                .map(|(_, _, held)| &**held)
                .collect();
            let derived = self
                .stored
                .iter()
                .any(|(_, tree)| deduced(tree).contains(attribute));
            for (_, tree) in &self.stored {
                let silent = read_values(tree, attribute).iter().any(|value| {
                    let needed = needed(value);
                    let has = |defined: &Defined| {
                        let Type::Record(members) = &defined.value else {
                            return true;
                        };
                        needed
                            .iter()
                            .all(|name| members.iter().any(|(member, _)| member == name))
                    };
                    match held.is_empty() {
                        true => !derived,
                        false => has(lost) && !held.iter().any(|held| has(held)),
                    }
                });
                if !silent {
                    continue;
                }
                let reader = deduced(tree)
                    .iter()
                    .flat_map(|into| self.state.relations.kept_under(into))
                    .map(|claim| format!("a rule of :{}", claim.name))
                    .min()
                    .unwrap_or_else(|| "a rule kept before".to_string());
                said.insert((
                    rule.clone(),
                    format!(
                        "{reader} reads of :{name} what only the definition `(retract {rule})` \
                         takes away gave, and finds nothing there now: retract that rule, and \
                         write it again over what takes the definition's place"
                    ),
                ));
            }
        }
        said.extend(self.misfitted());
        said.into_iter().collect()
    }

    /// What to warn of each rule kept whose write no definition left of the
    /// concepts it reads fits, where one did before the document last
    /// analyzed: what the write is warned of where it is written after the
    /// retraction. It is said of each rule retracted whose definition, were it
    /// the one the concept has, would fit the write, and where none would, of
    /// each that defined a concept the rule reads, or one such a concept is
    /// read of. A rule the document itself writes, one kept already
    /// included, is warned of where it is written.
    fn misfitted(&self) -> Vec<(Entity, String)> {
        use crate::phase::resolve::unmet_writes;
        let (Some(before), false) = (&self.before, self.lost.is_empty()) else {
            return Vec::new();
        };
        let mut said = Vec::new();
        let written = |rules: &Vec<Entity>| {
            let mut ruled = self.ruled.iter();
            ruled.any(|ruled| matches!(ruled, Ruled::Keeps { rules: new, .. } if new == rules))
        };
        // What the relations would be with one definition let go in place of
        // those its concept has left, found once a write is to be told of.
        // Beside those left it may fit nothing and still widen what they
        // bind: a float and a natural are `any` between them.
        let mut with: Vec<Option<crate::phase::Relations>> = vec![None; self.lost.len()];
        let kept = self.cores.iter();
        let kept = kept.filter(|(rules, _)| before.rules.contains(rules) && !written(rules));
        for (rules, core) in kept.flat_map(|(rules, cores)| cores.iter().map(move |it| (rules, it)))
        {
            let mut now = unmet_writes(core, &self.state.relations);
            if now.is_empty() {
                continue;
            }
            let was = unmet_writes(core, &before.relations);
            now.retain(|write, _| !was.contains_key(write));
            if now.is_empty() {
                continue;
            }
            let reached = self.reached(rules);
            let mut blamed = Vec::new();
            for (at, (rule, concept, lost)) in self.lost.iter().enumerate() {
                if !reached.contains(&concept.1) {
                    continue;
                }
                let relations = with[at].get_or_insert_with(|| {
                    let mut relations = self.state.relations.clone();
                    let left = relations.defined().get(concept).cloned();
                    relations.hold(concept, lost);
                    for other in left.iter().flatten() {
                        relations.undefine(concept, other);
                    }
                    relations.reshape(concept);
                    crate::phase::document::settle_reads(&mut relations);
                    relations
                });
                blamed.push((rule, unmet_writes(core, relations)));
            }
            for (write, message) in &now {
                let fitted = |unmet: &BTreeMap<_, _>| !unmet.contains_key(write);
                let any = blamed.iter().any(|(_, unmet)| fitted(unmet));
                for (rule, _) in blamed.iter().filter(|(_, unmet)| !any || fitted(unmet)) {
                    let message = format!("a rule kept concludes less without {rule}: {message}");
                    said.push(((*rule).clone(), message));
                }
            }
        }
        said
    }

    /// The attributes the rule kept as `rules` reads, and those the rules
    /// kept that derive one of them read, however far.
    fn reached(&self, rules: &[Entity]) -> BTreeSet<String> {
        let mut reached = BTreeSet::new();
        let own = self.stored.iter().filter(|(kept, _)| kept == rules);
        let mut next: Vec<String> = own.flat_map(|(_, tree)| read_attributes(tree)).collect();
        while let Some(attribute) = next.pop() {
            if !reached.insert(attribute.clone()) {
                continue;
            }
            let deriving = self
                .stored
                .iter()
                .filter(|(_, tree)| deduced(tree).contains(&attribute));
            next.extend(deriving.flat_map(|(_, tree)| read_attributes(tree)));
        }
        reached
    }

    /// Hold no more the definitions the trees `refused` of the document
    /// last analyzed gave concepts: no rule of them is installed.
    pub(crate) fn undefine_refused(&mut self, refused: &BTreeSet<usize>) {
        for (at, concept, definition) in self.state.relations.fresh_definitions().to_vec() {
            if refused.contains(&at) {
                self.undefine(&concept, &definition);
            }
        }
    }

    /// Hold `definition` of `concept` no more, unless a rule kept was
    /// installed of it, and say whether it was let go.
    fn undefine(&mut self, concept: &Concept, definition: &Arc<Defined>) -> bool {
        let still = self
            .definitions
            .iter()
            .any(|(_, other, kept)| other == concept && kept == definition);
        if !still {
            self.state.relations.undefine(concept, definition);
            self.undefined = true;
        }
        !still
    }

    /// Once a document's rules are all kept and retracted, in its order:
    /// an attribute a retracted rule derived into, and no rule kept
    /// derives into now, is no concept's any more, and a write of it is
    /// a plain claim's again.
    pub(crate) fn settle_derived(&mut self) {
        if std::mem::take(&mut self.undefined) {
            crate::phase::document::settle_reads(&mut self.state.relations);
        }
        for attribute in std::mem::take(&mut self.unrooted) {
            let kept: Vec<&Derivation> = self
                .derivations
                .iter()
                .map(|(_, derivation)| derivation)
                .filter(|derivation| derivation.attribute == attribute)
                .collect();
            let derived = !kept.is_empty()
                || self
                    .stored
                    .iter()
                    .any(|(_, tree)| deduced(tree).contains(&attribute));
            // What a definition retracted read is no more what to write.
            if !derived || !kept.is_empty() {
                self.state.relations.underive(&attribute);
            }
            for derivation in kept {
                self.state.relations.derive(derivation);
            }
        }
    }

    /// The sends the document this analyzer last checked makes, each by
    /// the tree that makes it and the attribute it writes.
    pub(crate) fn sent(&self) -> &[(usize, String)] {
        &self.state.sent
    }

    /// Whether a rule kept on a branch through this analyzer, and not
    /// retracted since, reads `attribute` as a premise.
    pub(crate) fn kept_reading(&self, attribute: &str) -> bool {
        self.stored
            .iter()
            .any(|(_, tree)| !read_values(tree, attribute).is_empty())
    }

    /// Whether a rule kept on a branch reads or writes the relation of
    /// `shaped`. None does for a document already on the branch: its view
    /// stands, whatever rule another replica wrote over the relation, and
    /// that rule's form is the one refused.
    pub(crate) fn stored_reading(&self, shaped: &crate::view::shape::Shaped) -> bool {
        if self.aside.is_some() {
            return false;
        }
        let only = std::collections::BTreeMap::from([(shaped.name.clone(), shaped.clone())]);
        self.stored
            .iter()
            .any(|(_, tree)| crate::view::shape::reads(tree, &only).is_some())
    }

    /// What each attribute a rule kept concludes is concluded from: the
    /// attributes those rules read, by the attribute.
    pub(crate) fn concluded_from(&self) -> BTreeMap<String, BTreeSet<String>> {
        use crate::phase::primitive::Definition;
        let mut from: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for (_, tree) in &self.stored {
            for attribute in deduced(tree) {
                let Ok(definition) = Definition::read(tree) else {
                    continue;
                };
                let read = definition.read_attributes().map(str::to_string);
                from.entry(attribute).or_default().extend(read);
            }
        }
        from
    }

    /// Keep no shape of `relation`.
    pub(crate) fn forget_shape(&mut self, relation: &str) {
        self.shapes.remove(relation);
    }

    /// Have the relations know the rules held by the name each defines, a
    /// concept's or an effect's.
    fn name_rules(&mut self) {
        use crate::phase::primitive::Definition;
        let mut named: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut name = |name: &str, rules: &[dialog_corpus::Entity]| {
            named
                .entry(name.trim_end_matches('*').to_string())
                .or_default()
                .extend(rules.iter().map(ToString::to_string));
        };
        for (rules, (concept, _), _) in &self.definitions {
            name(concept, rules);
        }
        for (rules, tree) in &self.stored {
            if let Ok(definition) = Definition::read(tree)
                && let Some(of) = definition.key("name").and_then(Syntax::as_label)
            {
                name(of, rules);
            }
        }
        for (rule, names) in &self.names {
            for said in names {
                name(said, std::slice::from_ref(rule));
            }
        }
        self.state.relations.name_rules(named);
    }

    /// Analyze `trees`, by the definitions in force and the ones among
    /// them: every tree but a definition is given analyzed. None of theirs
    /// is in force after ([`applied`](Self::applied)).
    ///
    /// Analysis does not stop at a refusal. It goes on to the end of
    /// the document and says every one, so an editor can show them all.
    /// A document with a refusal in it is refused whole: none of its
    /// trees comes back analyzed.
    ///
    /// Plumbing: an embedder applies a document with [`stage`](crate::stage)
    /// and [`answer`](crate::answer), and should prefer them over this.
    pub fn analyze(&self, trees: &[Syntax]) -> Analysis {
        self.clone().take(trees)
    }

    /// [`analyze`](Self::analyze) `trees` in a check's own copy, which
    /// keeps the definitions among them where nothing is refused.
    pub(crate) fn take(&mut self, trees: &[Syntax]) -> Analysis {
        self.name_rules();
        let mut trial = self.state.clone();
        let (analyzed, diagnostics) = trial.check(trees.to_vec());
        let analysis = Analysis {
            analyzed,
            origin: trial.origin.clone(),
            repeats: trial.repeats.clone(),
            diagnostics,
        };
        if analysis.refusals().next().is_some() {
            return Analysis {
                analyzed: Vec::new(),
                origin: Vec::new(),
                repeats: Vec::new(),
                ..analysis
            };
        }
        self.state = trial;
        analysis
    }

    /// Analyze `trees` form by form. A form that is refused gives no
    /// analyzed tree, and every other form gives its own; each refusal
    /// says the way to the form it is about. What the forms define is
    /// kept, so the analyzer is not left as it was when a form is
    /// refused, as it is by [`take`](Self::take).
    pub(crate) fn analyze_forms(&mut self, trees: &[Syntax]) -> Analysis {
        self.name_rules();
        let before = self.state.clone();
        let mut skipping: BTreeMap<usize, Error> = BTreeMap::new();
        let refusal = |of: &[Diagnostic]| {
            of.iter()
                .find_map(|diagnostic| diagnostic.refusal.clone())
                .unwrap_or_else(|| {
                    Error::Refused(of.first().map(|d| d.message.clone()).unwrap_or_default())
                })
        };
        // The refusals of each form refused, as they were first said: a
        // form refused declares nothing, so the document is analyzed
        // again without it, and what is said of it is what was.
        let mut said: BTreeMap<usize, Vec<Diagnostic>> = BTreeMap::new();
        for (form, of) in self.aside.iter().flatten() {
            skipping.insert(*form, refusal(of));
            said.insert(*form, of.clone());
        }
        self.state.skipping = skipping.clone();
        let at = |diagnostic: &Diagnostic| match diagnostic.path.first() {
            Some(Segment::Item(at)) if diagnostic.severity() == Severity::Error => Some(*at),
            _ => None,
        };
        let keep = |refused: BTreeSet<usize>,
                    diagnostics: &[Diagnostic],
                    skipping: &mut BTreeMap<usize, Error>,
                    said: &mut BTreeMap<usize, Vec<Diagnostic>>| {
            for form in refused {
                let of: Vec<Diagnostic> = diagnostics
                    .iter()
                    .filter(|diagnostic| at(diagnostic) == Some(form))
                    .cloned()
                    .collect();
                skipping.insert(form, refusal(&of));
                said.insert(form, of);
            }
        };
        // Read once a form is refused, and the forms to judge in the next
        // pass, where not all are.
        let mut names: Option<Names> = None;
        let mut touched: Option<BTreeSet<usize>> = None;
        loop {
            // A pass over what a refusal touches alone, beside the forms that
            // define what those read, which are not judged by it: a chain of
            // forms each refused for the one before is as many such passes,
            // each of a few forms (#1141). One that refuses none is followed
            // by a pass over every form, which judges what is left.
            if let (Some(judged), Some(names)) = (touched.take(), &names) {
                let gone = |at| skipping.contains_key(&at) || before.passing.contains(&at);
                let read = names.beside(&judged, gone);
                self.state = before.clone();
                self.state.passing = (0..trees.len()).filter(|at| !read.contains(at)).collect();
                let (_, diagnostics) = self.state.check(trees.to_vec());
                let refused: BTreeSet<usize> = diagnostics
                    .iter()
                    .filter_map(at)
                    .filter(|at| judged.contains(at))
                    .collect();
                if !refused.is_empty() {
                    touched = Some(names.touched(&refused));
                    keep(refused, &diagnostics, &mut skipping, &mut said);
                    continue;
                }
            }
            self.state = before.clone();
            self.state.skipping = skipping.clone();
            let (analyzed, diagnostics) = self.state.check(trees.to_vec());
            let refused: BTreeSet<usize> = diagnostics
                .iter()
                .filter_map(at)
                .filter(|at| !skipping.contains_key(at))
                .collect();
            if refused.is_empty() {
                let mut diagnostics: Vec<Diagnostic> = diagnostics
                    .into_iter()
                    .filter(|diagnostic| at(diagnostic).is_none_or(|at| !said.contains_key(&at)))
                    .collect();
                diagnostics.extend(said.into_values().flatten());
                // The refusals first, in the order of their forms.
                diagnostics.sort_by_key(|diagnostic| match at(diagnostic) {
                    Some(at) => (0, at),
                    None => (1, 0),
                });
                return Analysis {
                    analyzed,
                    origin: self.state.origin.clone(),
                    repeats: self.state.repeats.clone(),
                    diagnostics,
                };
            }
            let known = names.get_or_insert_with(|| Names::of(trees, &self.state.words));
            touched = Some(known.touched(&refused));
            keep(refused, &diagnostics, &mut skipping, &mut said);
        }
    }
}

/// Adds to `found` each sized float type written in `tree`, `float32` or
/// `float64`, with the way to it, `way` being that to `tree`:
/// `(claim (:a/b float32) …)`, `(float64 ?x)`, or `(:float32 ?x)`. Data
/// quoted holds no type, and a keyword alone, a case of an enum, and the
/// name of a record's member are names.
fn sized_floats(tree: &Syntax, way: &mut Path, found: &mut Vec<(Path, String)>) {
    let sized = |word: &str| crate::primitive::SIZED_FLOATS.contains(&word);
    let mut parts: Vec<(Segment, &Syntax)> = Vec::new();
    match tree {
        Syntax::Reference(word) if sized(word) => found.push((way.clone(), word.clone())),
        Syntax::Application(operator, operand) => {
            if matches!(tree.applies(), Some(QUOTE | QUASIQUOTE)) {
                return;
            }
            match operator.as_label().filter(|word| sized(word)) {
                Some(word) if operand.items.len() == 1 => {
                    let mut way = way.clone();
                    way.push(Segment::Operator);
                    found.push((way, word.to_string()));
                }
                _ => parts.push((Segment::Operator, operator)),
            }
            let items = operand.items.iter().enumerate();
            parts.extend(items.map(|(at, item)| (Segment::Item(at), item)));
            let terms = operand.terms.iter();
            parts.extend(terms.map(|(label, term)| (Segment::Term(label.clone()), term)));
        }
        Syntax::Tuple(items) => {
            let items = items.iter().enumerate();
            parts.extend(items.map(|(at, item)| (Segment::Item(at), item)));
        }
        Syntax::Map(entries) => {
            for (at, (key, value)) in entries.iter().enumerate() {
                if !matches!(key, Syntax::Reference(_)) {
                    parts.push((Segment::Key(at), key));
                }
                parts.push((Segment::Value(at), value));
            }
        }
        Syntax::Said(form, _) => sized_floats(form, way, found),
        Syntax::Reference(_) | Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) => {}
    }
    for (segment, part) in parts {
        way.push(segment);
        sized_floats(part, way, found);
        way.pop();
    }
}

/// The value of each premise of `tree`, a rule kept on a branch, that reads
/// `attribute`.
pub(crate) fn read_values(
    tree: &crate::syntax::Syntax,
    attribute: &str,
) -> Vec<crate::syntax::Syntax> {
    use crate::phase::primitive::{Definition, Premise, The};
    let Ok(definition) = Definition::read(tree) else {
        return Vec::new();
    };
    definition
        .when
        .into_iter()
        .chain(definition.unless)
        .filter_map(|premise| match premise {
            Premise::Fact(fact)
                if matches!(&fact.the, The::Attribute(read) if read == attribute) =>
            {
                Some(fact.is)
            }
            _ => None,
        })
        .collect()
}

/// What an analyzer held before a document that retracts a rule
/// ([`Analyzer::misfitted`]).
#[derive(Clone, Debug)]
struct Before {
    relations: crate::phase::claim::Relations,
    /// The entities each rule kept was installed as.
    rules: Vec<Vec<Entity>>,
}

/// The attributes the premises of `tree`, a rule kept on a branch, read.
pub(crate) fn read_attributes(tree: &crate::syntax::Syntax) -> Vec<String> {
    use crate::phase::primitive::{Definition, Premise, The};
    let Ok(definition) = Definition::read(tree) else {
        return Vec::new();
    };
    let premises = definition.when.into_iter().chain(definition.unless);
    premises
        .filter_map(|premise| match premise {
            Premise::Fact(fact) => match fact.the {
                The::Attribute(attribute) => Some(attribute),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

/// The members `value`, a premise's, reads that may not be missing: none
/// where it is no record.
fn needed(value: &crate::syntax::Syntax) -> Vec<String> {
    use crate::syntax::Syntax;
    let Syntax::Map(entries) = value else {
        return Vec::new();
    };
    entries
        .iter()
        .filter(|(_, value)| value.applies() != Some("option"))
        .filter_map(|(name, _)| match name {
            Syntax::Reference(name) if name != crate::pattern::REST => Some(name.clone()),
            _ => None,
        })
        .collect()
}

/// The attributes `tree`, a rule kept on a branch, derives into where it
/// is a deduction: what a concept's rule derives.
fn deduced(tree: &crate::syntax::Syntax) -> Vec<String> {
    use crate::phase::core::Kind;
    use crate::phase::primitive::{Definition, The};
    let Ok(definition) = Definition::read(tree) else {
        return Vec::new();
    };
    if definition.kind != Kind::Deduce {
        return Vec::new();
    }
    definition
        .assert
        .iter()
        .filter_map(|fact| match &fact.the {
            The::Attribute(attribute) => Some(attribute.clone()),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::check::check;
    use crate::written::{Point, Segment, Span};
    use crate::{parse, parse_written};

    /// A warning says the way to the form it is about, which the
    /// mapping the parser gave turns into a place in the text. An
    /// analyzed tree says which tree it came of.
    #[dialog_common::test]
    fn it_says_where_the_form_a_warning_is_about_is() -> Result<(), Error> {
        let text = "(claim :todo/add :the xyz.todo.add/text :as {:text text})
(claim :draft/text :the xyz.draft/text :as text)

(effect (?t :draft/text ?x) @name :draft/add
  (assert (:todo/add! {:text ?x})))
";
        let analyzer = Analyzer::new()?;
        let checked = check(&analyzer, text);
        let [warning] = checked.diagnostics() else {
            panic!("one warning: {:?}", checked.diagnostics());
        };
        assert_eq!(warning.message, "no rule reads this command");
        assert_eq!(warning.path, vec![Segment::Item(2)]);
        assert_eq!(
            warning.span,
            Some(Span {
                start: Point { line: 3, column: 0 },
                end: Point {
                    line: 4,
                    column: 35
                },
            })
        );
        Ok(())
    }

    #[dialog_common::test]
    fn it_gives_an_analyzed_tree_a_form_and_keeps_a_definition() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let analysis = analyzer.analyze(&parse(
            "(claim :todo/text :the xyz.todo/text :as text)
             (select (?t :todo/text ?x))",
        )?);
        assert!(
            analysis.diagnostics.is_empty(),
            "{:?}",
            analysis.diagnostics
        );
        assert_eq!(analysis.analyzed.len(), 1);
        assert_eq!(analysis.origin, vec![1]);
        Ok(())
    }

    #[dialog_common::test]
    fn it_says_what_nothing_defines_and_where() -> Result<(), Error> {
        let analyzer = Analyzer::new()?;
        let analysis = analyzer.analyze(&parse(
            "(claim :a/n :the xyz.a/n :as natural)
             (select (?x :a/n ?n) (nonesuch ?x))",
        )?);
        let [refused] = analysis.diagnostics.as_slice() else {
            panic!("one refusal: {:?}", analysis.diagnostics);
        };
        assert_eq!(refused.severity(), Severity::Error);
        assert!(matches!(&refused.refusal, Some(Error::Unknown(_))));
        assert_eq!(refused.path, vec![Segment::Item(1), Segment::Item(1)]);
        assert_eq!(refused.form.as_ref(), parse("(nonesuch ?x)")?.first());
        assert!(analysis.analyzed.is_empty());
        Ok(())
    }

    /// Analysis goes on past a refusal and says every one, each with
    /// where it is. A document with a refusal in it is refused whole:
    /// nothing of it comes back analyzed and no definition of it is
    /// kept, so it can be analyzed again once it is mended.
    #[dialog_common::test]
    fn it_says_every_refusal_of_a_document_and_keeps_nothing_of_it() -> Result<(), Error> {
        let broken = "(claim :todo/text :the xyz.todo/text :as text)
(claim :draft/text :the xyz.draft/text :as text)

(all (assert (?t :todo/text ?x))
     (retract (?t :draft/text ?x)))

(select (?t :todo/text ?x))

(deduce {:when #{(?t :todo/text ?x) (frobnicate ?t)}
         :assert #{(?t :seen/text ?x)}})
";
        let mut analyzer = Analyzer::new()?;
        let (trees, written) = parse_written(broken)?;
        let analysis = analyzer.analyze(&trees);
        let refusals: Vec<&Diagnostic> = analysis.refusals().collect();
        let [several, undeclared, unknown] = refusals.as_slice() else {
            panic!("three refusals: {:?}", analysis.diagnostics);
        };
        assert!(
            matches!(&undeclared.refusal, Some(Error::Undeclared(name)) if name == ":seen/text"),
            "{undeclared:?}"
        );
        assert!(
            matches!(&several.refusal, Some(Error::Unknown(said)) if said.starts_with("(all ")),
            "{several:?}"
        );
        assert_eq!(several.path, vec![Segment::Item(2)], "{several:?}");
        assert_eq!(
            written.span(&several.path).map(|span| span.start),
            Some(Point { line: 3, column: 0 })
        );
        assert!(matches!(
            &unknown.refusal,
            Some(Error::Refused(_) | Error::Unknown(_))
        ));
        assert_eq!(
            unknown.path,
            vec![
                Segment::Item(4),
                Segment::Term("when".into()),
                Segment::Value(1)
            ]
        );
        assert_eq!(
            written.span(&unknown.path),
            Some(Span {
                start: Point {
                    line: 8,
                    column: 36
                },
                end: Point {
                    line: 8,
                    column: 51
                },
            })
        );
        // The select in between is fine, and still nothing comes back.
        assert!(analysis.analyzed.is_empty());
        assert!(analysis.origin.is_empty());

        // The claim the refused document defined was not kept.
        let after = analyzer.analyze(&parse("(select (?t :todo/text ?x))")?);
        assert!(matches!(
            after
                .refusals()
                .next()
                .and_then(|refused| refused.refusal.as_ref()),
            Some(Error::Undeclared(_))
        ));

        // Mended, the same document is analyzed, and its declarations
        // kept once it is applied.
        let mended = "(claim :todo/text :the xyz.todo/text :as text)
(claim :draft/text :the xyz.draft/text :as text)
(claim :seen/text :the xyz.seen/text :as text)

(effect (?t :draft/text ?x)
  (assert (?t :todo/text ?x)))

(select (?t :todo/text ?x))

(assert (?t :seen/text ?x)
  (?t :todo/text ?x))
";
        let checked = crate::check::check(&analyzer, mended);
        let analysis = analyzer.analyze(&parse(mended)?);
        assert!(
            analysis.diagnostics.is_empty(),
            "{:?}",
            analysis.diagnostics
        );
        assert_eq!(analysis.origin, vec![3, 4, 5]);
        analyzer.applied(&checked);
        let after = analyzer.analyze(&parse("(select (?t :todo/text ?x))")?);
        assert!(after.diagnostics.is_empty());
        assert_eq!(after.analyzed.len(), 1);
        Ok(())
    }

    /// `tree` with the variable `from` named `to`, as a caller that builds
    /// trees itself may name it.
    fn renamed(tree: &Syntax, from: &str, to: &str) -> Syntax {
        match tree {
            Syntax::Variable(name) if name == from => Syntax::Variable(to.into()),
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(renamed(operator, from, to)),
                crate::syntax::Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(|item| renamed(item, from, to))
                        .collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), renamed(term, from, to)))
                        .collect(),
                },
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (renamed(key, from, to), renamed(value, from, to)))
                    .collect(),
            ),
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| renamed(item, from, to)).collect())
            }
            other => other.clone(),
        }
    }

    /// Trees a caller builds itself, not read from text, may name a
    /// variable the notation makes, `?z[1]` or `?[source]b`, or a name
    /// under its namespace. Both entry points that take trees refuse
    /// them as the reader would never give them.
    #[dialog_common::test]
    fn it_refuses_trees_that_name_what_the_notation_makes() -> Result<(), Error> {
        let trees = parse(
            "(claim :memo/text :the xyz.memo/text :as text)
             (claim :out/v :the xyz.out/v :as text)
             (assert (?t :out/v ?w) (?t :memo/text ?w))",
        )?;
        for made in ["z[1]", "[source]b"] {
            let trees: Vec<Syntax> = trees.iter().map(|tree| renamed(tree, "w", made)).collect();
            for (entry, analysis) in [
                ("analyze", Analyzer::new()?.analyze(&trees)),
                ("analyze_forms", Analyzer::new()?.analyze_forms(&trees)),
            ] {
                assert!(
                    analysis.diagnostics.iter().any(|diagnostic| matches!(
                        &diagnostic.refusal,
                        Some(Error::Reserved(name)) if name == &format!("?{made}")
                    )),
                    "{entry} {made}: {:?}",
                    analysis.diagnostics
                );
                assert!(analysis.analyzed.is_empty(), "{entry} {made}");
            }
        }
        Ok(())
    }
}
