//! The rules a shape is stored as.
//!
//! A rule whose head holds rows, or gathers them,
//!
//! ```clj
//! (rule (deduce (?l :grocery/list {:name ?n :items [... (distinct ?t)]}))
//!   (?l :list/name ?n) (?l :list/item* ?i) (?i :item/title ?t))
//! ```
//!
//! says two things of a list: a record of it, and the rows in the record.
//! Each is an ordinary rule of what the engine already runs, so that is
//! what the branch stores and a peer receives: one rule for each level of
//! rows, which folds the rows under one row above into a value, and the
//! author's rule, which reads that value where the rows stand.
//!
//! ```clj
//! (deduce {:when   #{(?l :list/item* ?i) (?i :item/title ?t) (?at = [?i])}
//!          :assert #{(?l :dialog.n.f.<hash>/list (list ?t :by ?at))}})
//! (deduce {:when   #{(?l :list/name ?n)
//!                    (?l :dialog.n.f.<hash>/list (option ?held)) (?none = [])
//!                    ({:source ?held :fallback ?none} coalesce ?rows)
//!                    (?value = {:name ?n :items [... ?rows]})}
//!          :assert #{(?l :grocery/list ?value)}})
//! ```
//!
//! A level's rule is a fold as a premise's is ([`crate::phase::fold`]): of
//! the same family, and named by a hash of the rule itself
//! ([`dialog_query::notation::fold`]), so two rules holding the same rows
//! store them once, and a branch takes a rule under such a name only where
//! the name is made from it.
//!
//! The rows of one level that stand under one row above are told by the
//! variables the level shares with what is above it. Where that is one
//! entity, the fold is of that entity; where it is several values, or one
//! that is no entity, of the entity derived from the record of them; where
//! it is nothing, of one entity for all.
//!
//! # What this makes is a stored format
//!
//! A page draws a view another program stored only where its form comes to
//! exactly the rule it stands beside ([`super::synced`]), and a program that
//! applies its unchanged text again stores nothing new only where it comes to
//! the same rules. So whatever this module makes of a shape, down to the order
//! of a record or the name of a level, is what every branch holds from 0.6 on.
//! To make other rules of a shape, keep this way beside the new one, give the
//! new one a version written with the form, and check a form that has none by
//! this way. The tests `it_stores_each_shape_as_it_did` and
//! `it_stores_each_view_as_it_did` pin the rules, and are never to be given new
//! numbers alone.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use dialog_query::DeductiveRule;
use dialog_query::notation::fold;
use dialog_query::rule::TypeEnv;

use crate::Error;
use crate::compile::{Defined, Kind, Step, Written, kind_of, rule_of};
use crate::phase::claim::Type;
use crate::phase::compile::{engine_absent, engine_premise, engine_read, with_definition};
use crate::phase::primitive::{Definition, Fact, Premise, Selector, The};
use crate::phase::{self, apply, keyword, member, option};
use crate::primitive::{self, LIST, QUASIQUOTE};
use crate::syntax::{Syntax, tagged};

#[cfg(feature = "repository")]
use super::kept;
use super::shape::spread::Gather;
use super::shape::{self, Part, Shape, Shaped};

/// What stands for the hash in a level's relation until the rule it is a
/// hash of is built.
const UNNAMED: &str = "unnamed";

/// The rules `shaped` is stored as, the author's last: `head` is the fact
/// the author's rule concludes, its value left to the shape.
pub(crate) fn rules(shaped: &Shaped, head: &Fact) -> Result<Vec<Defined<DeductiveRule>>, Error> {
    let mut split = Split {
        shaped,
        whole: shaped
            .premises
            .iter()
            .chain([&shaped.value])
            .cloned()
            .collect(),
        entities: entities(shaped),
        named: BTreeMap::new(),
        rules: Vec::new(),
    };
    // A level reads the ones inside it, which stand after it.
    for part in (1..shaped.parts.len()).rev() {
        split.level(part)?;
    }
    split.root(head)?;
    Ok(split.rules)
}

/// The variables of `shaped` some premise reads as a subject, and its own:
/// each an entity.
fn entities(shaped: &Shaped) -> BTreeSet<String> {
    let mut found: BTreeSet<String> = shape::names(&shaped.subject).into_iter().collect();
    for premise in shaped.parts.iter().flat_map(|part| &part.premises) {
        if let Some((_, Syntax::Variable(subject), _)) = shape::read_parts(premise) {
            found.insert(subject.clone());
        }
    }
    found
}

/// A level's fold, as the level above reads it.
#[derive(Clone)]
struct Level {
    /// The relation it is derived as.
    the: String,
    /// The variables its rows share with what is above them.
    under: Vec<String>,
    /// Whether each row stands beside what tells it apart, and may stand
    /// more than once.
    firsts: bool,
}

struct Split<'s> {
    shaped: &'s Shaped,
    /// Its premises and its value.
    whole: Vec<Syntax>,
    entities: BTreeSet<String>,
    named: BTreeMap<usize, Level>,
    rules: Vec<Defined<DeductiveRule>>,
}

/// The premises of one rule being made, each as the engine reads one.
#[derive(Default)]
struct Body {
    premises: Vec<Syntax>,
    made: usize,
}

impl Body {
    /// A variable of the rule's own, which no document can write.
    fn fresh(&mut self, what: &str) -> Syntax {
        self.made += 1;
        Syntax::Variable(tagged(what, &format!("level{}", self.made)))
    }

    fn push(&mut self, premise: &Premise) -> Result<(), Error> {
        self.premises.push(engine_premise(premise)?);
        Ok(())
    }

    /// A variable equal to `value`.
    fn equal(&mut self, what: &str, value: Syntax) -> Result<Syntax, Error> {
        let variable = self.fresh(what);
        self.push(&Premise::Constraint {
            left: variable.clone(),
            name: "=".into(),
            right: value,
        })?;
        Ok(variable)
    }

    /// A variable holding what `source` does, or `fallback` where it holds
    /// nothing.
    fn or(&mut self, what: &str, source: Syntax, fallback: Syntax) -> Result<Syntax, Error> {
        let fallback = match fallback {
            Syntax::Constant(_) => fallback,
            composite => self.equal("none", composite)?,
        };
        let variable = self.fresh(what);
        self.push(&Premise::Constraint {
            left: Syntax::Map(vec![
                (Syntax::Reference("source".into()), source),
                (Syntax::Reference("fallback".into()), fallback),
            ]),
            name: "coalesce".into(),
            right: variable.clone(),
        })?;
        Ok(variable)
    }

    /// What `formula` gives of the record `input`.
    fn formula(
        &mut self,
        what: &str,
        formula: &str,
        input: Vec<(String, Syntax)>,
    ) -> Result<Syntax, Error> {
        let output = self.fresh(what);
        self.push(&Premise::Formula {
            input: Syntax::Map(
                input
                    .into_iter()
                    .map(|(key, value)| (Syntax::Reference(key), value))
                    .collect(),
            ),
            name: formula.into(),
            output: output.clone(),
        })?;
        Ok(output)
    }

    /// The rule concluding `head` of these premises.
    fn rule(&self, head: &Fact) -> Result<Defined<DeductiveRule>, Error> {
        let mut when = Vec::new();
        let mut unless = Vec::new();
        for premise in &self.premises {
            match phase::wrapped(premise, "unless") {
                Some(absent) => unless.push(primitive::premise(absent)?),
                None => when.push(primitive::premise(premise)?),
            }
        }
        let steps = rule_of(
            Kind::Deduce,
            None,
            Default::default(),
            when,
            unless,
            vec![Written {
                retract: false,
                read: primitive::read(&engine_read(head)?)?,
            }],
            &head.form(),
        )?;
        let (when, unless) = phase::read_back::premises(&self.premises)?;
        let written = Definition {
            kind: phase::core::Kind::Deduce,
            when,
            unless,
            assert: vec![head.clone()],
            retract: Vec::new(),
            keys: Vec::new(),
        };
        match <[Step; 1]>::try_from(with_definition(steps, &written)?) {
            Ok([Step::Deduce(rule)]) => Ok(*rule),
            _ => Err(Error::Refused(format!(
                "{} is stored as a rule, and no premise of it reads a fact",
                head.form()
            ))),
        }
    }
}

/// `rule`, which a branch is to hold: what no replica reads back is refused
/// where it is written, before the commit would.
fn readable(rule: Defined<DeductiveRule>) -> Result<Defined<DeductiveRule>, Error> {
    let stored = rule.stored();
    #[cfg(feature = "repository")]
    if kept::was_read(&rule.this(), &stored) {
        return Ok(rule);
    }
    match DeductiveRule::restore(&stored) {
        Ok(_) => Ok(rule),
        Err(error) => Err(Error::Refused(format!(
            "the value is nested too deep for a replica to read its rule back: conclude a part of \
             it by a rule of its own and place that ({error})"
        ))),
    }
}

impl Split<'_> {
    /// The rule folding the rows of `part` that stand under one row above.
    fn level(&mut self, part: usize) -> Result<(), Error> {
        let shaped = self.shaped;
        let level = &shaped.parts[part];
        let above = above(shaped, part);
        let outer: BTreeSet<String> = names_of(shaped, &above);
        let mut read = names_of(shaped, &[part]);
        read.extend(
            level
                .children
                .iter()
                .flat_map(|child| self.named[child].under.clone()),
        );
        // The rows stand under what tells the ones above apart. A variable
        // they share that does not, the item a group of several is made of, is
        // no part of that: which of them a row above has is read in the fold,
        // by the premises that lead there.
        let (told, reads) = self.told_above(&above);
        let shared: BTreeSet<String> = read
            .into_iter()
            .filter(|name| outer.contains(name))
            .collect();
        let known = shape::determined(&told.iter().cloned().collect(), &reads);
        let several = shared.iter().any(|name| !known.contains(name));
        let under: BTreeSet<String> = match several {
            false => shared,
            true => {
                let shown = shared.into_iter().filter(|name| known.contains(name));
                shown.chain(told.iter().cloned()).collect()
            }
        };
        let mut reads = reads;
        reads.extend(level.premises.iter().cloned());
        let under = shape::placed(under, &told, &reads, &self.whole);
        let mut body = Body::default();
        // The level is read under what the rows above bind: by its own
        // premises where they bind that, and by the ones above with them
        // where they do not.
        let bound = bound(&level.premises);
        if several || under.iter().any(|name| !bound.contains(name)) {
            for part in &above {
                body.premises
                    .extend(shaped.parts[*part].premises.iter().cloned());
            }
        }
        for premise in &level.premises {
            if !body.premises.contains(premise) {
                body.premises.push(premise.clone());
            }
        }
        // A member an entry holds at two keys is one row, where it first
        // stands: it is listed beside what tells it apart, for the read to
        // keep the first of.
        let firsts = level.gather.is_none()
            && level
                .premises
                .iter()
                .filter_map(shape::entry)
                .any(|(_, key)| level.order.iter().any(|order| key.contains(order)));
        let folded = match (level.gather, &level.row) {
            (Some(gather), Shape::Hole(of)) => {
                apply(gather.word(), vec![Syntax::Variable(of.clone())])
            }
            _ => {
                let row = self.value(&level.row, &mut body)?;
                let row = match row {
                    Syntax::Variable(_) => row,
                    built => body.equal("row", built)?,
                };
                let at = self.position(level, &mut body)?;
                let row = match firsts {
                    false => row,
                    true => {
                        let member = self.told(&level.identity, &mut body)?;
                        body.equal("pair", Syntax::Tuple(vec![Syntax::Tuple(member), row]))?
                    }
                };
                apply(LIST, vec![row, keyword("by"), at])
            }
        };
        let word = level.gather.map_or(LIST, Gather::word);
        let the = self.folded(&under, word, folded, body)?;
        self.named.insert(part, Level { the, under, firsts });
        Ok(())
    }

    /// What tells the rows of the parts `above` apart, the root's first, in
    /// the order they stand in, and the premises that read them.
    fn told_above(&self, above: &[usize]) -> (Vec<String>, Vec<Syntax>) {
        let mut told = shape::names(&self.shaped.subject);
        let mut reads = Vec::new();
        for part in above.iter().map(|part| &self.shaped.parts[*part]) {
            for name in part.identity.iter().chain(&part.order) {
                if !told.contains(name) {
                    told.push(name.clone());
                }
            }
            reads.extend(part.premises.iter().cloned());
        }
        (told, reads)
    }

    /// The relation the rule folding `folded` by `word` over `body` derives,
    /// of the entity `under` gives, the rule kept among the others.
    fn folded(
        &mut self,
        under: &[String],
        word: &str,
        folded: Syntax,
        mut body: Body,
    ) -> Result<String, Error> {
        let of = self.subject(under, &mut body)?;
        self.negations(&mut body)?;
        let head = |domain: &str| Fact {
            layer: Syntax::Blank,
            selector: Selector::One,
            the: The::Attribute(format!("{domain}/{word}")),
            of: of.clone(),
            is: folded.clone(),
            deduced: None,
        };
        let unnamed = body.rule(&head(&format!(
            "{}.{UNNAMED}",
            dialog_query::notation::FOLDED
        )))?;
        let the = fold::name(&unnamed)
            .ok_or_else(|| Error::Refused(format!("{} is no fold", Syntax::to_string(&folded))))?;
        let domain = the
            .split_once('/')
            .map_or(the.as_str(), |(domain, _)| domain);
        let rule = readable(body.rule(&head(domain))?)?;
        if !self.rules.iter().any(|held| held.rule == rule.rule) {
            self.rules.push(rule);
        }
        Ok(the)
    }

    /// Each premise of `body` that must not hold and is more than one to
    /// the engine, a read of a value by its parts, read as how many rows
    /// hold it: a rule counts them, and there must be no count.
    fn negations(&mut self, body: &mut Body) -> Result<(), Error> {
        for at in 0..body.premises.len() {
            let Some(absent) = phase::wrapped(&body.premises[at], "unless") else {
                continue;
            };
            if !several(absent) {
                continue;
            }
            let absent = absent.clone();
            let bound: BTreeSet<String> = body
                .premises
                .iter()
                .filter(|premise| phase::wrapped(premise, "unless").is_none())
                .flat_map(shape::names)
                .collect();
            let under = shape::names(&absent)
                .into_iter()
                .filter(|name| bound.contains(name));
            let under = shape::placed(under, &[], std::slice::from_ref(&absent), &self.whole);
            let mut counted = Body::default();
            // What the read is asked by and does not bind itself is a
            // variable it reads all the same: a part of the value.
            counted.premises.push(absent);
            let one = counted.equal("one", Syntax::Constant(Value::Boolean(true)))?;
            let the = self.folded(&under, "count", apply("count", vec![one]), counted)?;
            let of = self.subject(&under, body)?;
            let read = engine_absent(&Fact {
                layer: Syntax::Blank,
                selector: Selector::One,
                the: The::Attribute(the),
                of,
                is: Syntax::Blank,
                deduced: None,
            })?;
            body.premises[at] = apply("unless", vec![read]);
        }
        Ok(())
    }

    /// The author's rule.
    fn root(&mut self, head: &Fact) -> Result<(), Error> {
        let part = &self.shaped.parts[0];
        let mut body = Body {
            premises: part.premises.clone(),
            made: 0,
        };
        let value = self.value(&part.row, &mut body)?;
        let is = match value {
            Syntax::Variable(_) => value,
            built => body.equal("value", built)?,
        };
        // What is concluded of no entity in particular is of one the
        // relation gives: a read by `_` finds it, as it does any other.
        let of = match &head.of {
            Syntax::Blank => body.formula(
                "of",
                "entity-from",
                vec![("relation".into(), keyword(&self.shaped.name))],
            )?,
            written => written.clone(),
        };
        self.negations(&mut body)?;
        let rule = readable(body.rule(&Fact {
            of,
            is,
            ..head.clone()
        })?)?;
        self.rules.push(rule);
        Ok(())
    }

    /// Where a row of `level` stands: the order it is written in, then what
    /// tells it apart, as the rows of a mount stand
    /// ([`RowKey`](super::mount::RowKey)).
    fn position(&self, level: &Part, body: &mut Body) -> Result<Syntax, Error> {
        let mut at = self.told(&level.order, body)?;
        at.extend(self.told(&level.identity, body)?);
        body.equal("at", Syntax::Tuple(at))
    }

    /// What tells rows apart by the variables `by`: the value of each, or no
    /// bytes at all where a read finds none, which is another row and
    /// stands before any that has one.
    fn told(&self, by: &[String], body: &mut Body) -> Result<Vec<Syntax>, Error> {
        by.iter()
            .map(|name| {
                let variable = Syntax::Variable(name.clone());
                match optional(&body.premises, name) {
                    true => body.or("told", variable, Syntax::Constant(Value::Bytes(Vec::new()))),
                    false => Ok(variable),
                }
            })
            .collect()
    }

    /// The entity the rows standing under `under` are folded of.
    fn subject(&self, under: &[String], body: &mut Body) -> Result<Syntax, Error> {
        if let [one] = under
            && self.entities.contains(one)
        {
            return Ok(Syntax::Variable(one.clone()));
        }
        let mut record: Vec<(String, Syntax)> = under
            .iter()
            .enumerate()
            .map(|(at, name)| (format!("v{at}"), Syntax::Variable(name.clone())))
            .collect();
        // Rows that share nothing with what is above them stand under it
        // all the same: a record of nothing names no entity.
        if record.is_empty() {
            record.push(("all".into(), Syntax::Constant(Value::Boolean(true))));
        }
        body.formula("under", "entity-from", record)
    }

    /// The read of what `level` folds of `of`, `held`, which may be nothing.
    fn fold(&self, level: &Level, of: Syntax, held: &Syntax) -> Premise {
        Premise::Fact(Box::new(Fact {
            layer: Syntax::Blank,
            selector: Selector::One,
            the: The::Attribute(level.the.clone()),
            of,
            is: apply("option", vec![held.clone()]),
            deduced: None,
        }))
    }

    /// The rows of `part`, as the row above it reads them.
    fn rows(&self, part: usize, body: &mut Body) -> Result<Syntax, Error> {
        let level = &self.named[&part];
        let of = self.subject(&level.under, body)?;
        let held = body.fresh("held");
        body.push(&self.fold(level, of, &held))?;
        let none = match self.shaped.parts[part].gather {
            None => Syntax::Tuple(Vec::new()),
            Some(gather) => shape::as_gathered(gather, None),
        };
        let rows = body.or("rows", held, none)?;
        match level.firsts {
            false => Ok(rows),
            true => body.formula("firsts", "collection-firsts", vec![("of".into(), rows)]),
        }
    }

    /// What the entry `key` of a record holds where it may be left out: the
    /// variable of the value the one row of `part` holds under that key, and
    /// of none where there is no row.
    ///
    /// The part is a level of rows as any other, `[{:title ["by " ?who]}]` or
    /// `[]`; a record with no entry stands for none, and is taken apart by an
    /// entry that may be missing.
    fn held(&self, key: &Syntax, part: usize, body: &mut Body) -> Result<Syntax, Error> {
        let level = &self.named[&part];
        let of = self.subject(&level.under, body)?;
        let held = body.fresh("held");
        body.push(&self.fold(level, of, &held))?;
        let none = Syntax::Tuple(vec![Syntax::Map(Vec::new())]);
        let rows = body.or("rows", held, none)?;
        let found = apply("option", vec![body.fresh("part")]);
        body.push(&Premise::Constraint {
            left: rows,
            name: "=".into(),
            right: Syntax::Tuple(vec![Syntax::Map(vec![(key.clone(), found.clone())])]),
        })?;
        Ok(found)
    }

    /// `event`, a handler's as a template writes it, with the variable of what
    /// each part of it that may be left out holds in its place.
    fn event(&self, key: &Syntax, event: &Shape, body: &mut Body) -> Result<Syntax, Error> {
        if let Some(Shape::Repeat(part)) = shape::optional(event) {
            return self.held(&attribute(key), *part, body);
        }
        Ok(match event {
            Shape::Record(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.event(key, value, body)?)))
                    .collect::<Result<_, Error>>()?,
            ),
            other => shape::written(other),
        })
    }

    /// The value `shape` is, over what `body` binds, the rows in it read
    /// there.
    fn value(&self, shape: &Shape, body: &mut Body) -> Result<Syntax, Error> {
        Ok(match shape {
            Shape::Literal(literal) => built(literal),
            Shape::Hole(name) => Syntax::Variable(name.clone()),
            Shape::Repeat(part) | Shape::Gathered(part) => self.rows(*part, body)?,
            Shape::Record(entries) => {
                let mut held = Vec::new();
                for (key, value) in entries {
                    held.push(match (key, value) {
                        (Syntax::Reference(name), _) if name.starts_with("on/") => {
                            let event = self.event(key, value, body)?;
                            match shape::optional(value) {
                                // The handler as a whole: the form, or none.
                                Some(Shape::Repeat(_)) => (attribute(key), event),
                                _ => handler(name, &event),
                            }
                        }
                        // The send of a handler, a part of its own.
                        (Syntax::Reference(name), Shape::Apply(..))
                            if name == "assert" && shape::is_event(value) =>
                        {
                            let send = shape::authored(&shape::written(value));
                            (key.clone(), apply(QUASIQUOTE, vec![send]))
                        }
                        _ if let Some(Shape::Repeat(part)) = shape::optional(value) => {
                            (key.clone(), self.held(key, *part, body)?)
                        }
                        _ => (key.clone(), self.value(value, body)?),
                    });
                }
                Syntax::Map(held)
            }
            Shape::Tuple(items) => {
                let mut held = Vec::new();
                let mut run: Option<Syntax> = None;
                for item in items {
                    let Shape::Repeat(part) = item else {
                        held.push(self.value(item, body)?);
                        continue;
                    };
                    let rows = self.rows(*part, body)?;
                    // The engine builds a list of one run, so what stands
                    // up to a second is a list of its own, joined to it.
                    if run.replace(rows.clone()).is_some() {
                        let first =
                            body.equal("first", Syntax::Tuple(std::mem::take(&mut held)))?;
                        let joined = body.formula(
                            "joined",
                            "collection-concatenate",
                            vec![("first".into(), first), ("second".into(), rows)],
                        )?;
                        held.push(crate::pattern::rest(joined));
                    } else {
                        held.push(crate::pattern::rest(rows));
                    }
                }
                Syntax::Tuple(held)
            }
            Shape::Apply(..) => {
                if let Some(inner) = shape::optional(shape) {
                    return Ok(apply("option", vec![self.value(inner, body)?]));
                }
                if let Some(inner) = shape::untyped(shape) {
                    return self.value(inner, body);
                }
                apply(QUASIQUOTE, vec![shape::written(shape)])
            }
        })
    }
}

/// A value with no variable in it as a rule builds it: a handler in it the
/// form it is.
fn built(literal: &Syntax) -> Syntax {
    match literal {
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| match key {
                    Syntax::Reference(name) if name.starts_with("on/") => handler(name, value),
                    _ => (key.clone(), built(value)),
                })
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(built).collect()),
        other => other.clone(),
    }
}

/// `key`, an attribute's, as an author writes it: `onclick` for the event of
/// a template `on/click`.
fn attribute(key: &Syntax) -> Syntax {
    match key {
        Syntax::Reference(name) if name.starts_with("on/") => {
            Syntax::Reference(format!("on{}", &name[3..]))
        }
        other => other.clone(),
    }
}

/// The attribute `name`, an `on/<kind>`, and its event as an author writes
/// them, the event a form as data.
fn handler(name: &str, event: &Syntax) -> (Syntax, Syntax) {
    let written = shape::as_written(&Syntax::Map(vec![(
        Syntax::Reference(name.to_string()),
        event.clone(),
    )]));
    match written {
        Syntax::Map(mut entries) if entries.len() == 1 => {
            let (key, event) = entries.remove(0);
            (key, apply(QUASIQUOTE, vec![event]))
        }
        other => (Syntax::Reference(name.to_string()), other),
    }
}

/// The parts above `part`, the root first.
fn above(shaped: &Shaped, part: usize) -> Vec<usize> {
    let mut line = Vec::new();
    let mut at = shaped.parts[part].parent;
    while let Some(part) = at {
        line.push(part);
        at = shaped.parts[part].parent;
    }
    line.reverse();
    line
}

/// The variables `parts` read and show, and the subject's where the root is
/// one of them.
fn names_of(shaped: &Shaped, parts: &[usize]) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for part in parts {
        if *part == 0 {
            found.extend(shape::names(&shaped.subject));
        }
        let part = &shaped.parts[*part];
        found.extend(part.premises.iter().flat_map(shape::names));
        found.extend(part.holes.iter().cloned());
    }
    found
}

/// The variables `premises` bind by reading a fact.
fn bound(premises: &[Syntax]) -> BTreeSet<String> {
    premises
        .iter()
        .filter(|premise| shape::read_parts(premise).is_some())
        .flat_map(shape::names)
        .collect()
}

/// Whether the read `premise` is more than one premise to the engine: it
/// takes a value apart, or an entry by a key a variable gives.
fn several(premise: &Syntax) -> bool {
    fn apart(term: &Syntax) -> bool {
        match term {
            Syntax::Map(_) | Syntax::Tuple(_) => true,
            Syntax::Application(_, operand) => {
                phase::is_data(term)
                    || operand.items.iter().any(apart)
                    || matches!(operand.terms.get("key"), Some(Syntax::Variable(_)))
            }
            _ => false,
        }
    }
    shape::read_parts(premise).is_some_and(|(_, _, term)| apart(term))
}

/// Whether every value `shaped` comes to is known to be the record `said`, a
/// type as a claim writes one, by what the engine infers of the variables of
/// the rule it is stored as.
///
/// A read says the record of the concept it is written through, or one its
/// author wrote, and neither is always the one the rule was judged by. A
/// program that keeps the shape may answer such a read from it only where the
/// engine, which every other program asks, would leave out nothing. `false`
/// says that this is not known, not that a value does not fit.
pub(crate) fn fits(shaped: &Shaped, said: &Syntax) -> bool {
    let (Ok(Type::Record(members)), Syntax::Map(held)) = (Type::read(said), &shaped.value) else {
        return false;
    };
    // A member that may be missing can stand in a repeat, under no key.
    let plain = held.iter().all(|(key, _)| member(key).is_some());
    let inferred = shaped.rule().and_then(|rule| {
        let analysis = rule.analysis();
        let premises = match &analysis.authored {
            Some(authored) => &authored.premises,
            None => &analysis.premises,
        };
        TypeEnv::infer(premises).ok()
    });
    members.iter().all(|(name, field)| {
        let any = field.kind == Type::Any;
        let held = held.iter().find(|(key, _)| member(key) == Some(name));
        let Some((_, held)) = held else {
            return field.optional && (plain || any);
        };
        // A member the head writes `(option ?x)` is `?x`, or is missing.
        let written = option(held);
        match written.unwrap_or(held) {
            Syntax::Variable(variable) => {
                let missing = written.is_some() || optional(&shaped.premises, variable);
                let (Ok(kind), true) = (kind_of(&field.kind), field.optional || !missing) else {
                    return false;
                };
                // The engine's rule calls its subject `this`, and any other
                // variable as an author writes it.
                let named = match *variable == shaped.entity {
                    true => "this".to_string(),
                    false => format!("?{variable}"),
                };
                any || inferred
                    .as_ref()
                    .and_then(|inferred| inferred.get(&named))
                    .is_some_and(|held| kind.includes(&held.clone().required()))
            }
            Syntax::Constant(value) => {
                any || kind_of(&field.kind).is_ok_and(|kind| kind.admits(value))
            }
            Syntax::Blank => false,
            counted if Gather::of(counted) == Some(Gather::Count) => {
                any || field.kind.word() == Some("natural")
            }
            // One the head types is of that type.
            typed => {
                any || phase::typed(typed)
                    .is_some_and(|(word, _)| field.kind == Type::Word(word.to_string()))
                    && (field.optional || written.is_none())
            }
        }
    })
}

/// Whether a read among `premises` may find nothing for `name`, or a record
/// one takes apart may hold nothing for it.
fn optional(premises: &[Syntax], name: &str) -> bool {
    let apart = |premise: &Syntax| match premise {
        Syntax::Application(_, operand) if premise.applies() == Some("==") => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .any(|term| shape::may_miss(term, name)),
        _ => false,
    };
    premises.iter().any(apart)
        || premises
            .iter()
            .filter_map(shape::read_parts)
            .any(|(_, _, term)| shape::may_miss(term, name))
}
