//! The rule a shape is stored as.
//!
//! A rule whose head holds rows, or gathers them,
//!
//! ```clj
//! (rule (deduce (?l :grocery/list {:name ?n :items [... (distinct ?t)]}))
//!   (?l :list/name ?n) (?l :list/item* ?i) (?i :item/title ?t))
//! ```
//!
//! says two things of a list: a record of it, and the rows in the record. It
//! is one rule all the same, and stored as one: each level of rows is a premise
//! of it that gathers, a query of its own that says what it reads, what its
//! rows stand under and the order they stand in
//! ([`Collected`](dialog_query::definition::Collected)).
//!
//! ```clj
//! (deduce {:when   #{(?l :list/name ?n)
//!                    ({:of ?t :per [?l] :order [?t]
//!                      :when #{(?l :list/item* ?i) (?i :item/title ?t)}} list ?rows)}
//!          :assert #{(?l :grocery/list {:name ?n :items [... ?rows]})}})
//! ```
//!
//! How the engine works a gather out is its own, and nothing of it is stored
//! ([`DeductiveRule::steps`]).
//!
//! The rows of one level that stand under one row above are told by the
//! variables the level shares with what is above it.
//!
//! # What this makes is a stored format
//!
//! A page draws a view another program stored only where its form comes to
//! exactly the rule it stands beside ([`super::synced`]), and a program that
//! applies its unchanged text again stores nothing new only where it comes to
//! the same rules. So whatever this module makes of a shape, down to the order
//! of a record or the level a premise is read in, is what every branch holds from 0.6 on.
//! To make other rules of a shape, keep this way beside the new one, give the
//! new one a version written with the form, and check a form that has none by
//! this way. The tests `it_stores_each_shape_as_it_did` and
//! `it_stores_each_view_as_it_did` pin the rules, and are never to be given new
//! numbers alone.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use dialog_query::DeductiveRule;
use dialog_query::definition::Lowered;
use dialog_query::rule::TypeEnv;

use crate::Error;
use crate::compile::{Defined, kind_of};
use crate::phase::claim::Type;
use crate::phase::compile::engine_premise;
use crate::phase::defined::{Gathering, gathering};
use crate::phase::primitive::{Fact, Premise};
use crate::phase::{self, apply, keyword, member, option};
use crate::primitive::{LIST, QUASIQUOTE};
use crate::syntax::{Syntax, tagged};

#[cfg(feature = "repository")]
use super::kept;
use super::shape::spread::Gather;
use super::shape::{self, Shape, Shaped};

/// The word of a gather that gives the one row there is, where there is one.
const FIRST: &str = "first";

/// The rule `shaped` is stored as: `head` is the fact it concludes, its value
/// left to the shape.
pub(crate) fn rule(shaped: &Shaped, head: &Fact) -> Result<Defined<DeductiveRule>, Error> {
    Split::of(shaped)?.root(head)
}

/// What a rule reads that counts, or gathers a set of, what its premises
/// find ([`gathers`]).
pub(crate) struct Counted {
    /// Its premises, but for those of what it gathers.
    pub(crate) when: Vec<Syntax>,
    /// Those that put what it gives together.
    pub(crate) beside: Vec<Syntax>,
    /// The gathers, as a definition says them.
    pub(crate) within: Vec<Value>,
    /// What each entry of the value gives, in their order.
    pub(crate) gives: Vec<Syntax>,
}

/// The names given in a rule that [`gathers`] is asked for more than once.
#[derive(Default)]
pub(crate) struct Given {
    /// The names no variable made for the rule has.
    pub(crate) taken: BTreeSet<String>,
    /// How many were made in its own conditions.
    made: usize,
}

/// What `shaped` gathers, a record whose entries are gathers alone.
pub(crate) fn gathers(shaped: &Shaped, given: &mut Given) -> Result<Counted, Error> {
    let mut split = Split::of(shaped)?;
    split.taken.append(&mut given.taken);
    let part = &shaped.parts[0];
    let mut body = Body::of(0, part.premises.clone());
    body.made = given.made;
    shape::settled(&mut body.premises, &split.whole, &split.told);
    let written = body.premises.len();
    let gives = match split.value(&part.row, &mut body)? {
        Syntax::Map(entries) => entries.into_iter().map(|(_, gives)| gives).collect(),
        one => vec![one],
    };
    given.taken = split.taken;
    given.made = body.made;
    let beside = body.premises.split_off(written);
    Ok(Counted {
        when: body.premises,
        beside,
        within: body.gathers,
        gives,
    })
}

/// `definition`, a deduction, as the rule a branch is to hold.
pub(crate) fn deduced(
    definition: dialog_query::definition::Definition,
) -> Result<Defined<DeductiveRule>, Error> {
    #[cfg(feature = "repository")]
    if let Ok(named) = definition.named()
        && let Some(rule) = kept::take_read(named.entity())
    {
        return Ok(Defined {
            rule,
            definition: Some(definition),
        });
    }
    match definition.lower() {
        Ok(Lowered::Deduce(rule)) => readable(Defined {
            rule: *rule,
            definition: Some(definition),
        }),
        Ok(Lowered::Induce(_)) => Err(Error::Refused("the rule deduces nothing".into())),
        Err(error) => Err(Error::Refused(error.to_string())),
    }
}

impl<'s> Split<'s> {
    fn of(shaped: &'s Shaped) -> Result<Self, Error> {
        let mut split = Split {
            shaped,
            whole: shaped
                .premises
                .iter()
                .chain([&shaped.value])
                .cloned()
                .collect(),
            taken: BTreeSet::new(),
            told: shaped
                .parts
                .iter()
                .flat_map(|part| part.identity.iter().chain(&part.order))
                .cloned()
                .collect(),
            named: BTreeMap::new(),
        };
        let mut written = Vec::new();
        for premise in split.whole.iter().chain([&shaped.subject]) {
            premise.variables(&mut written);
        }
        split.taken.extend(written);
        // A level reads the ones inside it, which stand after it.
        for part in (1..shaped.parts.len()).rev() {
            split.level(part)?;
        }
        Ok(split)
    }
}

/// A level of rows, as the level above reads it.
#[derive(Clone)]
struct Level {
    /// What it gathers by.
    word: &'static str,
    /// What each row is.
    row: Syntax,
    /// The variables its rows share with what is above them.
    under: Vec<String>,
    /// The variables its rows stand in the order of.
    by: Vec<String>,
    /// What it reads.
    body: Body,
}

struct Split<'s> {
    shaped: &'s Shaped,
    /// Its premises and its value.
    whole: Vec<Syntax>,
    /// The names no variable made here has.
    taken: BTreeSet<String>,
    /// What tells the rows of a level apart, and what they stand in the order of.
    told: BTreeSet<String>,
    named: BTreeMap<usize, Level>,
}

/// What a gather is, but for the variable of what it gives: its word, its row,
/// the variables it is of and by, and its premises. Two that are the
/// same are one, `{:n (count ?i) :of (count ?i)}`.
type Same = (String, Syntax, [Vec<String>; 2], Vec<Syntax>, Vec<Value>);

/// The premises of one query being made, each as the engine reads one.
#[derive(Clone)]
struct Body {
    premises: Vec<Syntax>,
    /// Those of them that gather, as a definition says them.
    gathers: Vec<Value>,
    /// What each of them gives, by what it is.
    given: Vec<(Same, Syntax)>,
    /// The part whose rows it reads, which tells its variables from another's.
    part: usize,
    made: usize,
}

impl Body {
    fn of(part: usize, premises: Vec<Syntax>) -> Self {
        Body {
            premises,
            gathers: Vec::new(),
            given: Vec::new(),
            part,
            made: 0,
        }
    }

    /// A variable of the rule's own, which no document can write.
    fn fresh(&mut self, what: &str) -> Syntax {
        self.made += 1;
        Syntax::Variable(tagged(what, &format!("level{}.{}", self.part, self.made)))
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
}

/// `rule`, which a branch is to hold: what no replica reads back is refused
/// where it is written, before the commit would.
fn readable(rule: Defined<DeductiveRule>) -> Result<Defined<DeductiveRule>, Error> {
    let body = rule.stored();
    #[cfg(feature = "repository")]
    if kept::was_read(&rule.this(), &body) {
        return Ok(rule);
    }
    match DeductiveRule::restore(&body) {
        Ok(_) => Ok(rule),
        Err(error) => Err(Error::Refused(format!(
            "the value is nested too deep for a replica to read its rule back: conclude a part of \
             it by a rule of its own and place that ({error})"
        ))),
    }
}

impl Split<'_> {
    /// What gathers the rows of `part` that stand under one row above.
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
        let mut body = Body::of(part, Vec::new());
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
        shape::settled(&mut body.premises, &self.whole, &self.told);
        let row = match (level.gather, &level.row) {
            (Some(_), Shape::Hole(of)) => Syntax::Variable(of.clone()),
            _ => self.value(&level.row, &mut body)?,
        };
        // Where a row stands: the order it is written in, then what tells it
        // apart, as the rows of a mount stand ([`RowKey`](super::mount::RowKey)).
        let by = match level.gather {
            Some(_) => Vec::new(),
            None => {
                let told = level.identity.iter();
                let told = told.filter(|name| !level.order.contains(name));
                level.order.iter().chain(told).cloned().collect()
            }
        };
        let level = Level {
            word: level.gather.map_or(LIST, Gather::word),
            row,
            under,
            by,
            body,
        };
        self.named.insert(part, level);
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

    /// The rule.
    fn root(&mut self, head: &Fact) -> Result<Defined<DeductiveRule>, Error> {
        let part = &self.shaped.parts[0];
        let mut body = Body::of(0, part.premises.clone());
        shape::settled(&mut body.premises, &self.whole, &self.told);
        let is = self.value(&part.row, &mut body)?;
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
        // One that reads nothing holds, whatever is stored: its value is what
        // it says.
        let is = match body.premises.is_empty() && body.gathers.is_empty() {
            true => body.equal("value", is)?,
            false => is,
        };
        let taken = std::mem::take(&mut self.taken);
        let head = Fact {
            of,
            is,
            ..head.clone()
        };
        deduced(gathering(&body.premises, body.gathers, &[head], taken)?)
    }

    /// The premise of `body` that gathers the rows of `part` by `word`, and
    /// what it gives.
    fn gathered(
        &mut self,
        part: usize,
        word: Option<&str>,
        body: &mut Body,
    ) -> Result<Syntax, Error> {
        let level = self.named[&part].clone();
        // A part that may be left out is a record of its one entry.
        let row = match (&level.row, word) {
            (Syntax::Map(entries), Some(FIRST)) if entries.len() == 1 => &entries[0].1,
            (row, _) => row,
        };
        let word = word.unwrap_or(level.word);
        let same: Same = (
            word.to_string(),
            row.clone(),
            [level.under.clone(), level.by.clone()],
            level.body.premises.clone(),
            level.body.gathers.clone(),
        );
        if let Some((_, gives)) = body.given.iter().find(|(given, _)| *given == same) {
            return Ok(gives.clone());
        }
        let gives = body.fresh("rows");
        let gather = Gathering {
            word,
            is: row,
            of: &level.under,
            by: &level.by,
            when: &level.body.premises,
            within: level.body.gathers,
            gives: &gives,
        };
        body.gathers.push(gather.defined(&mut self.taken)?);
        body.given.push((same, gives.clone()));
        Ok(gives)
    }

    /// The rows of `part`, as the row above it reads them.
    fn rows(&mut self, part: usize, body: &mut Body) -> Result<Syntax, Error> {
        self.gathered(part, None, body)
    }

    /// What the entry of a record holds where it may be left out: the
    /// variable of what the one row of `part` is, and of none where there is no
    /// row.
    fn held(&mut self, part: usize, body: &mut Body) -> Result<Syntax, Error> {
        let part = self.gathered(part, Some(FIRST), body)?;
        Ok(apply("option", vec![part]))
    }

    /// `event`, a handler's as a template writes it, with the variable of what
    /// each part of it that may be left out holds in its place.
    fn event(&mut self, event: &Shape, body: &mut Body) -> Result<Syntax, Error> {
        if let Some(Shape::Repeat(part)) = shape::optional(event) {
            return self.held(*part, body);
        }
        Ok(match event {
            Shape::Record(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.event(value, body)?)))
                    .collect::<Result<_, Error>>()?,
            ),
            other => shape::written(other),
        })
    }

    /// The value `shape` is, over what `body` binds, the rows in it read
    /// there.
    fn value(&mut self, shape: &Shape, body: &mut Body) -> Result<Syntax, Error> {
        Ok(match shape {
            Shape::Literal(literal) => built(literal),
            Shape::Hole(name) => Syntax::Variable(name.clone()),
            Shape::Repeat(part) | Shape::Gathered(part) => self.rows(*part, body)?,
            Shape::Record(entries) => {
                let mut held = Vec::new();
                for (key, value) in entries {
                    held.push(match (key, value) {
                        (Syntax::Reference(name), _) if name.starts_with("on/") => {
                            let event = self.event(value, body)?;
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
                            (key.clone(), self.held(*part, body)?)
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

/// The variables `premises` bind by reading a fact. One that may find none
/// holds of whatever it is asked of, so it says of nothing which that is.
fn bound(premises: &[Syntax]) -> BTreeSet<String> {
    premises
        .iter()
        .filter(|premise| shape::read_parts(premise).is_some_and(|(_, _, term)| finds(term)))
        .flat_map(shape::names)
        .collect()
}

/// Whether a read whose term is `term` holds only where it finds a fact.
fn finds(term: &Syntax) -> bool {
    let Syntax::Application(_, operand) = term else {
        return true;
    };
    !shape::is_option(term) && operand.items.iter().all(finds)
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
                let named = format!("?{variable}");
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
