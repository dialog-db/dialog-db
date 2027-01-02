//! A set pattern: what parts a set into the members each of its parts
//! holds.
//!
//! ```text
//! #{ "pinned", ["due", ?when], ...["tag", ?tags], ...?others }
//! ```
//!
//! A part says which members it holds, and nothing says how they are
//! found. A part written alone holds exactly one member; a run, a part
//! written after `...`, holds every member that fits it, however many.
//! Of the parts it fits, a member is in the more specific
//! ([`Pattern::specificity`]), and in both of two that each say more
//! than the other under some key of a map
//! ([`Specificity::Crossed`]): of `...{ email: ?e }` and
//! `...{ phone: ?n }`, a member with both keys is in each. A more
//! specific part takes a member from every part it is above, so
//! `...{ email: ?e, phone: ?n }` beside the two takes that member from
//! both. A member that fits no part means the set does not match; a run
//! of a variable or of a blank, the least specific there is, lets every
//! other member through.
//!
//! Neither the order the parts are written in nor the order a set
//! keeps its members in is part of what a set pattern means. So two
//! parts written alike, which hold the same members, are refused where
//! the pattern is made ([`SetPatternError`]). The parts are kept in an
//! order of the pattern's own, the same however they were written and
//! whatever its variables are called, so one pattern is one spelling.
//!
//! What a part binds:
//!
//! - a part written alone, the variables of its pattern, from its one
//!   member;
//! - a run of a variable, the set of the members it holds;
//! - a run of a map, a list or a set of patterns, each variable of it
//!   the list of what it took of each member, in the order the set
//!   keeps them, as the run of a list pattern does.
//!
//! Whether a member fits a part is asked of the member and the part's
//! pattern alone: a variable of the pattern is the pattern's own there
//! and takes any value, one written twice the same value both times.
//! What the rest of a rule binds a variable to is compared after the
//! set is parted, and a set whose parts hold other values than the row
//! does is not matched. It never moves a member to another part.

use std::cmp::Ordering;
use std::fmt;

use thiserror::Error;

use super::{Pattern, Unmade, unify_leaf};
use crate::concept::query::growth::{Room, largest};
use crate::corpus::{Composite, Value};
use crate::error::EvaluationError;
use crate::selection::Match;
use crate::term::Term;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use dialog_corpus::{CompositeDraft, CompositeKind, CompositePart};

/// A set pattern: the parts a set is parted into. See the
/// [module](self).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SetPattern {
    /// The parts, a more specific part before a less specific one it
    /// shares a member with, and otherwise by how each is written with
    /// its variables unnamed.
    parts: Vec<SetPart>,
    /// The parts, by their places, that can hold one member with neither
    /// the more specific ([`Specificity::Crossed`]), the earlier of the
    /// two first. A member that fits both is in both. It follows from
    /// the parts, and is kept so that a set is parted without comparing
    /// them again.
    crossed: Crossed,
    /// Whether this is the set of what its parts are
    /// ([`SetPattern::of`]), which is built and parts nothing.
    built: bool,
}

/// One part of a set pattern: the pattern of the members it holds, and
/// whether it holds exactly one or every one that fits.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SetPart {
    pattern: Pattern,
    run: bool,
}

impl SetPart {
    /// A part that holds exactly one member, which matches `pattern`.
    pub fn one(pattern: impl Into<Pattern>) -> Self {
        Self {
            pattern: pattern.into(),
            run: false,
        }
    }

    /// A part that holds every member that fits `pattern`, however
    /// many: what is written after `...`.
    pub fn run(pattern: impl Into<Pattern>) -> Self {
        Self {
            pattern: pattern.into(),
            run: true,
        }
    }

    /// The pattern of the members this part holds.
    pub fn pattern(&self) -> &Pattern {
        &self.pattern
    }

    /// Whether this part holds every member that fits it, where a part
    /// written alone holds exactly one.
    pub fn is_run(&self) -> bool {
        self.run
    }

    /// This part as a refusal shows it, which is how an author writes it: a
    /// variable with one `?`, whether its name holds that already or not.
    fn said(&self) -> String {
        let part = said(&self.pattern);
        match self.run {
            true => format!("... {part}"),
            false => part,
        }
    }
}

/// `pattern` as an author writes it ([`SetPart::said`]).
fn said(pattern: &Pattern) -> String {
    let rest = |term: &Term<Any>| format!("... {}", said_term(term));
    match pattern {
        Pattern::Term(term) => said_term(term),
        Pattern::Map(map) => {
            let entries = map.entries().iter().map(|(key, part)| match key {
                Value::String(name) => format!(":{name} {}", said(part)),
                key => format!("{} {}", said_value(key), said(part)),
            });
            let parts: Vec<String> = entries.chain(map.rest().map(rest)).collect();
            format!("{{{}}}", parts.join(" "))
        }
        Pattern::List(list) => {
            let run = match list.each() {
                Some(each) => Some(format!("... {}", said(each))),
                None => list.run().map(rest),
            };
            let items = list.items().iter().map(said);
            let parts: Vec<String> = (items.chain(run))
                .chain(list.after().iter().map(said))
                .collect();
            match list.is_tuple() {
                true => format!("[{}]", parts.join(" ")),
                false => format!("({})", parts.join(" ")),
            }
        }
        Pattern::Set(set) => {
            let parts: Vec<String> = set.parts().iter().map(SetPart::said).collect();
            format!("#{{{}}}", parts.join(" "))
        }
    }
}

fn said_term(term: &Term<Any>) -> String {
    match term {
        Term::Constant(value) => said_value(value),
        Term::Variable { name: None, .. } => "_".into(),
        Term::Variable {
            name: Some(name), ..
        } => match name.strip_prefix('?').unwrap_or(name) {
            // No author writes a bracket in a name: it was made for a `_`.
            made if made.contains('[') => "_".into(),
            written => format!("?{written}"),
        },
    }
}

fn said_value(value: &Value) -> String {
    match value {
        Value::String(text) => format!("{text:?}"),
        Value::UnsignedInt(number) => number.to_string(),
        Value::SignedInt(number) => number.to_string(),
        Value::Boolean(held) => held.to_string(),
        value => format!("{value:?}"),
    }
}

/// How the part of a set pattern is written: a run after `...`.
impl fmt::Display for SetPart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.run {
            true => write!(f, "...{}", self.pattern),
            false => write!(f, "{}", self.pattern),
        }
    }
}

/// Why a set pattern cannot be made: a part written alone is no member
/// written out, or two of its parts hold the same members, or how they
/// are written does not tell.
///
/// Each is refused where the pattern is made, which is where its author
/// can act: a rule that holds it is never accepted and then found to
/// part a set one way on one replica and another way on another.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SetPatternError {
    /// A part written without `...` holds a variable or a blank. Such a
    /// part is one member written out, a constant: which member of a
    /// set a variable there would be is nothing a set says, and a set
    /// pattern gives one row.
    #[error(
        "a set pattern says `{part}` without `...`, and it holds a variable or a blank. Beside \
         `...`, under `unless` and in a set that is made, such a part is one member written \
         out. Write `... {part}` to take every \
         member that fits, or `... ?rest` and a premise `(?rest collection-member ?member)` \
         to have a row for each member"
    )]
    VariablePart {
        /// The part, as it is written.
        part: Box<str>,
    },
    /// Two parts written alone, or two runs, fit the same members and
    /// neither is the more specific: they are written alike. Where a
    /// member may be in one part only ([`SetPattern::order`]), also two
    /// that each say more than the other under some key of a map.
    #[error(
        "a set pattern says `{first}` and `{second}`, which can hold the same member, and \
         neither is the more specific: nothing says which of the two a member that fits both \
         is in. Write them so that one is more specific than the other from its left (a part \
         written out is more specific than a variable){}",
        way_out(*maps)
    )]
    EqualSpecificity {
        /// One of the two parts, as it is written.
        first: String,
        /// The other.
        second: String,
        /// Whether the two are maps that each take other entries and
        /// each say an entry the other does not: the map of the
        /// entries of both, written as a part of its own, then takes
        /// the members that fit both.
        maps: bool,
    },
    /// A part written alone and a run fit the same members and neither
    /// is the more specific: the part would be one of the members the
    /// run holds, and no order of a set says which.
    #[error(
        "a set pattern says `{part}` for one member and `{run}` for every member, and the two \
         fit the same members: a set has no first member, so nothing says which one `{part}` \
         is. Write `{run}` alone, and where the set must hold a member say so by a premise \
         over what the run takes; where a first member is meant, use a list"
    )]
    PartAndRun {
        /// The part written alone.
        part: String,
        /// The run.
        run: String,
    },
    /// Whether the two parts can hold one member, or which is the more
    /// specific, cannot be told from how they are written.
    #[error(
        "a set pattern says `{first}` and `{second}`, and whether one member can fit both, or \
         which of the two is the more specific, cannot be told from how they are written. \
         Write them so that they differ in a part written out, from the left"
    )]
    CannotTell {
        /// One of the two parts, as it is written.
        first: String,
        /// The other.
        second: String,
    },
}

/// What [`SetPatternError::EqualSpecificity`] adds of two maps that the
/// map of the entries of both tells apart.
fn way_out(maps: bool) -> &'static str {
    match maps {
        true => {
            "; of these two, which each take other entries, write the map of the entries \
             of both as a part of its own"
        }
        false => "",
    }
}

/// Two parts of a set pattern that have no order, by their places among
/// the parts given ([`SetPattern::order`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unordered {
    /// Why the two have no order.
    pub why: Why,
    /// The place of one of the two: of the part written alone, where
    /// the other is a run.
    pub first: usize,
    /// The place of the other.
    pub second: usize,
}

/// Why two parts of a set pattern have no order: what each
/// [`SetPatternError`] says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// See [`SetPatternError::EqualSpecificity`]: `maps` as there.
    EqualSpecificity {
        /// Whether the map of the entries of both would tell the two
        /// apart.
        maps: bool,
    },
    /// See [`SetPatternError::PartAndRun`].
    PartAndRun,
    /// See [`SetPatternError::CannotTell`].
    CannotTell,
}

impl Unordered {
    /// The refusal of the two, each as the engine writes the part of
    /// `parts` it is.
    fn among(&self, parts: &[SetPart]) -> SetPatternError {
        self.said_of(parts[self.first].said(), parts[self.second].said())
    }

    /// The refusal of the two parts, each as it is written: `first`
    /// and `second` are what the parts at [`Self::first`] and
    /// [`Self::second`] are written as.
    pub fn said_of(&self, first: String, second: String) -> SetPatternError {
        match self.why {
            Why::EqualSpecificity { maps } => SetPatternError::EqualSpecificity {
                first,
                second,
                maps,
            },
            Why::PartAndRun => SetPatternError::PartAndRun {
                part: first,
                run: second,
            },
            Why::CannotTell => SetPatternError::CannotTell { first, second },
        }
    }
}

/// How specific one pattern is beside another: which of the two a value
/// that fits both belongs to. See [`Pattern::specificity`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Specificity {
    /// The pattern is the more specific of the two.
    More,
    /// The other is.
    Less,
    /// The two are written alike, whatever their variables are called:
    /// what fits one fits the other.
    Level,
    /// One value may fit both, and each says more than the other
    /// somewhere that has no left to decide by, the keys of a map: `{
    /// email: ?e }` and `{ phone: ?n }`, which each take other entries.
    Crossed,
    /// No value fits both.
    Apart,
    /// How they are written does not tell.
    Unknown,
}

impl Specificity {
    /// This, said of the other pattern.
    fn turned(self) -> Self {
        match self {
            Specificity::More => Specificity::Less,
            Specificity::Less => Specificity::More,
            other => other,
        }
    }
}

/// The names a pattern has met so far, reading it from its left: a
/// variable met again says that two places hold one value, which a
/// variable met first does not.
type Met<'a> = Vec<&'a str>;

/// Every variable of `pattern` noted as met.
fn meet<'a>(pattern: &'a Pattern, met: &mut Met<'a>) {
    for name in pattern.variables() {
        if !met.contains(&name) {
            met.push(name);
        }
    }
}

/// Whether the variable `term` was met before in its pattern, noting
/// it. A blank is never met.
fn again<'a>(term: &'a Term<Any>, met: &mut Met<'a>) -> bool {
    match term.name() {
        Some(name) if met.contains(&name) => true,
        Some(name) => {
            met.push(name);
            false
        }
        None => false,
    }
}

/// What a walk of the parts of two patterns has found so far: nothing
/// that tells them apart, or a part that cannot be told.
struct Walk {
    unknown: bool,
    crossed: bool,
}

impl Walk {
    fn new() -> Self {
        Self {
            unknown: false,
            crossed: false,
        }
    }

    /// Take what the next parts, from the left, say. `Some` where that
    /// decides the whole: the parts are apart, or one is more specific
    /// and nothing before it was left untold.
    fn step(&mut self, found: Specificity) -> Option<Specificity> {
        match found {
            Specificity::Apart => Some(Specificity::Apart),
            Specificity::More | Specificity::Less if !self.unknown => Some(found),
            // After a part that cannot be told, only parts that are
            // apart say anything of the whole.
            Specificity::More | Specificity::Less | Specificity::Level => None,
            // A later part may still decide: only the maps have no left.
            Specificity::Crossed => {
                self.crossed = true;
                None
            }
            Specificity::Unknown => {
                self.unknown = true;
                None
            }
        }
    }

    /// What the walk says where no part decided: `level` where every
    /// part was told and none was crossed.
    fn end(&self, level: Specificity) -> Specificity {
        match (self.unknown, self.crossed) {
            (true, _) => Specificity::Unknown,
            (false, true) => Specificity::Crossed,
            (false, false) => level,
        }
    }
}

impl Pattern {
    /// How specific this pattern is beside `other`, decided from the
    /// left: the two are compared part by part in the order written,
    /// and the first part where one says more than the other decides.
    ///
    /// - A part written out, a constant or a map, a list or a set of
    ///   patterns, is more specific than a variable; a variable the
    ///   pattern has named before, which says that two places hold one
    ///   value, is more specific than one it names first, or a blank.
    ///   So `["assert", ?fact]` is more specific than `[?kind, "b"]`.
    /// - A list of exactly its items is more specific than one that
    ///   takes any number after them.
    /// - A map has no left. One map pattern is more specific than
    ///   another where it says at least as much under every key and
    ///   more under one; two that each say more than the other
    ///   somewhere are [`Specificity::Crossed`]. A variable under two of
    ///   its keys, which says that they hold one value, says more unless
    ///   the other says that too, by a variable or by constants.
    /// - Two patterns no value fits both of, `["assert", ?a]` and
    ///   `["retract", ?a]`, are [`Specificity::Apart`]. Once a part
    ///   from the left has decided, the parts after it are not read, so
    ///   two patterns may be called one more specific than the other
    ///   that are in fact apart: nothing depends on the order of two
    ///   patterns no value fits both of.
    ///
    /// A variable is read as the pattern's own, whatever a rule binds
    /// it to elsewhere, and the type it declares is not read.
    pub fn specificity(&self, other: &Pattern) -> Specificity {
        compare(self, other, &mut Vec::new(), &mut Vec::new())
    }
}

fn compare<'a>(
    this: &'a Pattern,
    other: &'a Pattern,
    met: &mut Met<'a>,
    other_met: &mut Met<'a>,
) -> Specificity {
    match (this, other) {
        (Pattern::Term(this), Pattern::Term(other)) => match (this, other) {
            (Term::Constant(this), Term::Constant(other)) => {
                match this == other || this.same_number(other) {
                    true => Specificity::Level,
                    false => Specificity::Apart,
                }
            }
            (Term::Constant(_), _) => Specificity::More,
            (_, Term::Constant(_)) => Specificity::Less,
            (this, other) => match (again(this, met), again(other, other_met)) {
                (true, false) => Specificity::More,
                (false, true) => Specificity::Less,
                _ => Specificity::Level,
            },
        },
        (Pattern::Term(Term::Constant(value)), written) => constant(value, written),
        (written, Pattern::Term(Term::Constant(value))) => constant(value, written).turned(),
        (Pattern::Term(_), _) => Specificity::Less,
        (_, Pattern::Term(_)) => Specificity::More,
        // No value is both a tuple and a list.
        (Pattern::List(this), Pattern::List(other)) if this.kind() != other.kind() => {
            Specificity::Apart
        }
        (Pattern::List(this), Pattern::List(other)) => lists(this, other, met, other_met),
        (Pattern::Map(this), Pattern::Map(other)) => maps(this, other, met, other_met),
        (Pattern::Set(_), Pattern::Set(_)) => match (this.as_value(), other.as_value()) {
            (Some(this), Some(other)) if this == other => Specificity::Level,
            (Some(_), Some(_)) => Specificity::Apart,
            _ => Specificity::Unknown,
        },
        _ => Specificity::Apart,
    }
}

/// How specific the constant `value` is beside `written`, a map, a list
/// or a set of patterns.
fn constant(value: &Value, written: &Pattern) -> Specificity {
    if written.is_constant() {
        return match written.as_value() {
            Some(written) if written == *value => Specificity::Level,
            Some(_) => Specificity::Apart,
            None => Specificity::Unknown,
        };
    }
    match loose(written).take_apart(value, &mut Match::new()) {
        Ok(true) => Specificity::More,
        Ok(false) => Specificity::Apart,
        Err(_) => Specificity::Unknown,
    }
}

/// The pattern an item of a list's run matches: the pattern written
/// for each, or anything.
fn run_item(list: &super::ListPattern) -> Pattern {
    match list.each() {
        Some(each) => each.clone(),
        None => Pattern::Term(Term::blank()),
    }
}

fn lists<'a>(
    this: &'a super::ListPattern,
    other: &'a super::ListPattern,
    met: &mut Met<'a>,
    other_met: &mut Met<'a>,
) -> Specificity {
    let (open, other_open) = (this.run().is_some(), other.run().is_some());
    let least = this.items().len() + this.after().len();
    let other_least = other.items().len() + other.after().len();
    // The shortest list each takes: one may end before a last item that may be
    // absent.
    let shortest = |list: &super::ListPattern, least: usize| {
        least - usize::from(list.optional_last().is_some())
    };
    // No list is of a length both take.
    let apart = |least: usize, other: &super::ListPattern, other_least: usize| {
        least < shortest(other, other_least)
    };
    match (open, other_open) {
        (false, _) if apart(least, other, other_least) => return Specificity::Apart,
        (_, false) if apart(other_least, this, least) => return Specificity::Apart,
        _ => {}
    }
    let mut walk = Walk::new();
    match (open, other_open) {
        (false, false) => {
            for (at, (item, other_item)) in this.items().iter().zip(other.items()).enumerate() {
                let ends = this.optional_last().is_some() && at + 1 == least;
                let other_ends = other.optional_last().is_some() && at + 1 == other_least;
                let found = match (ends, other_ends) {
                    (false, false) => compare(item, other_item, met, other_met),
                    // Both may be absent, and each takes any value.
                    (true, true) => Specificity::Level,
                    // An item that may be absent says less than one that is
                    // there.
                    (true, false) => Specificity::Less,
                    (false, true) => Specificity::More,
                };
                if let Some(decided) = walk.step(found) {
                    return decided;
                }
            }
            // The one that is an item shorter says that there is none.
            walk.end(match least.cmp(&other_least) {
                Ordering::Less => Specificity::More,
                Ordering::Equal => Specificity::Level,
                Ordering::Greater => Specificity::Less,
            })
        }
        // A list of exactly its items beside one that takes any number:
        // each item stands where an item, an item of the run or a last
        // item of the other does.
        (false, true) | (true, false) => {
            let (exact, taking, turned) = match open {
                false => (this, other, false),
                true => (other, this, true),
            };
            // Which lists one that may end before its last item takes beside
            // one that takes any number is not told: only what stands before
            // tells the two apart.
            if exact.optional_last().is_some() {
                if !taking.after().is_empty() {
                    return Specificity::Unknown;
                }
                walk.unknown = true;
            }
            let each = run_item(taking);
            let first = taking.items().len();
            let last = exact.items().len() - taking.after().len();
            for (at, item) in exact.items().iter().enumerate() {
                let found = if at < first {
                    compare(item, &taking.items()[at], &mut Vec::new(), &mut Vec::new())
                } else if at >= last {
                    compare(
                        item,
                        &taking.after()[at - last],
                        &mut Vec::new(),
                        &mut Vec::new(),
                    )
                } else {
                    compare(item, &each, &mut Vec::new(), &mut Vec::new())
                };
                let found = match turned {
                    true => found.turned(),
                    false => found,
                };
                if let Some(decided) = walk.step(found) {
                    return decided;
                }
            }
            // Alike in every item: the one that says how many is the
            // more specific.
            walk.end(match turned {
                true => Specificity::Less,
                false => Specificity::More,
            })
        }
        (true, true) => {
            let front = this.items().len().max(other.items().len());
            for at in 0..front {
                let found = match (this.items().get(at), other.items().get(at)) {
                    (Some(item), Some(other_item)) => compare(item, other_item, met, other_met),
                    // An item beside an item of the other's run, which
                    // may be one of its last items instead where it has
                    // some.
                    (Some(item), None) if other.after().is_empty() => {
                        match compare(item, &run_item(other), &mut Vec::new(), &mut Vec::new()) {
                            Specificity::Level => Specificity::More,
                            found => found,
                        }
                    }
                    (None, Some(other_item)) if this.after().is_empty() => {
                        match compare(
                            &run_item(this),
                            other_item,
                            &mut Vec::new(),
                            &mut Vec::new(),
                        ) {
                            Specificity::Level => Specificity::Less,
                            found => found,
                        }
                    }
                    _ => Specificity::Unknown,
                };
                // An item of a run that is apart from an item written
                // says only that the run holds no item there.
                let found = match (found, this.items().len() == other.items().len()) {
                    (Specificity::Apart, false) => Specificity::Unknown,
                    (found, _) => found,
                };
                if let Some(decided) = walk.step(found) {
                    return decided;
                }
            }
            let runs = compare(
                &run_item(this),
                &run_item(other),
                &mut Vec::new(),
                &mut Vec::new(),
            );
            // Two runs with nothing alike hold no item in common, and
            // both still hold the list with none.
            let runs = match runs {
                Specificity::Apart => Specificity::Unknown,
                found => found,
            };
            if let Some(decided) = walk.step(runs) {
                return decided;
            }
            if this.after().len() != other.after().len() {
                return Specificity::Unknown;
            }
            for (item, other_item) in this.after().iter().zip(other.after()) {
                let found = compare(item, other_item, &mut Vec::new(), &mut Vec::new());
                if let Some(decided) = walk.step(found) {
                    return decided;
                }
            }
            walk.end(Specificity::Level)
        }
    }
}

fn maps<'a>(
    this: &'a super::MapPattern,
    other: &'a super::MapPattern,
    met: &mut Met<'a>,
    other_met: &mut Met<'a>,
) -> Specificity {
    let (closed, other_closed) = (this.rest().is_none(), other.rest().is_none());
    let (mut more, mut less, mut unknown) = (false, false, false);
    // The entries have no order, so a variable is met again under a key
    // only where the pattern named it before the map. One under two keys
    // of the map ties their values, which is read of the whole map below.
    let (before, other_before) = (met.clone(), other_met.clone());
    for (key, part) in this.entries() {
        let optional = part.optional_member().is_some();
        match other.entries().iter().find(|(named, _)| named == key) {
            Some((_, other_part)) => {
                match (optional, other_part.optional_member().is_some()) {
                    // Both may be absent, and each takes any value.
                    (true, true) => {}
                    // A member that may be absent says less than one
                    // that is there.
                    (true, false) => less = true,
                    (false, true) => more = true,
                    (false, false) => match compare(
                        part,
                        other_part,
                        &mut before.clone(),
                        &mut other_before.clone(),
                    ) {
                        Specificity::Apart => return Specificity::Apart,
                        Specificity::More => more = true,
                        Specificity::Less => less = true,
                        Specificity::Unknown => unknown = true,
                        Specificity::Crossed => (more, less) = (true, true),
                        Specificity::Level => {}
                    },
                }
                // A comparison that stopped early left the rest of the
                // two parts unread.
                meet(part, met);
                meet(other_part, other_met);
            }
            // A key the other cannot hold: a member that may be absent
            // is then absent, and the other, which says so, says more.
            None if other_closed && optional => {
                less = true;
                meet(part, met);
            }
            None if other_closed => return Specificity::Apart,
            // A key the other leaves to its rest: a member that may be
            // absent and takes any value says nothing of it either.
            None => {
                more |= !optional;
                meet(part, met);
            }
        }
    }
    for (key, other_part) in other.entries() {
        if this.entries().iter().any(|(named, _)| named == key) {
            continue;
        }
        let optional = other_part.optional_member().is_some();
        match (closed, optional) {
            (true, true) => more = true,
            (true, false) => return Specificity::Apart,
            (false, optional) => less |= !optional,
        }
        meet(other_part, other_met);
    }
    // A map of exactly its entries says more than one that takes
    // others.
    match (closed, other_closed) {
        (true, false) => more = true,
        (false, true) => less = true,
        _ => {}
    }
    more |= ties_more(this, other);
    less |= ties_more(other, this);
    match (unknown, more, less) {
        (true, _, _) => Specificity::Unknown,
        (false, true, false) => Specificity::More,
        (false, false, true) => Specificity::Less,
        (false, true, true) => Specificity::Crossed,
        (false, false, false) => Specificity::Level,
    }
}

/// What a pattern asks where another names a variable.
#[derive(Clone, PartialEq)]
enum Asked {
    /// What the pattern written there matches.
    Of(Pattern),
    /// Nothing that can be told.
    Untold,
}

impl Asked {
    /// Whether what is asked at the two places holds them to one value.
    fn same(&self, other: &Asked) -> bool {
        match (self, other) {
            (Asked::Of(this), Asked::Of(other)) => match (this.as_value(), other.as_value()) {
                (Some(this), Some(other)) => this == other || this.same_number(&other),
                // Two blanks match two values, and a type is not read.
                (None, None) => loose(this) == loose(other) && !this.has_blank(),
                _ => false,
            },
            _ => false,
        }
    }
}

/// Whether `this`, by a variable it names under several keys, says that
/// two values are one where `other` does not: `{from: ?x, to: ?x}` beside
/// `{from: 1, to: ?y}`, and not beside `{from: 1, to: 1}`.
fn ties_more(this: &super::MapPattern, other: &super::MapPattern) -> bool {
    let mut asked: Vec<(&str, Asked)> = Vec::new();
    entries_asked(this, other, &mut asked);
    asked.iter().enumerate().any(|(at, (name, first))| {
        asked[at + 1..]
            .iter()
            .any(|(again, second)| again == name && !first.same(second))
    })
}

/// Note what `other` asks under each key of `this`.
fn entries_asked<'a>(
    this: &'a super::MapPattern,
    other: &super::MapPattern,
    asked: &mut Vec<(&'a str, Asked)>,
) {
    for (key, part) in this.entries() {
        match other.entries().iter().find(|(named, _)| named == key) {
            Some((_, other_part)) => note(part, other_part, asked),
            // A member that may be absent, of a key the other cannot hold,
            // is absent, and ties nothing.
            None if other.rest().is_none() && part.optional_member().is_some() => {}
            None => untold(part, asked),
        }
    }
}

/// Note what `other` asks where `this`, written at the same place, names
/// each of its variables.
fn note<'a>(this: &'a Pattern, other: &Pattern, asked: &mut Vec<(&'a str, Asked)>) {
    match (this, other) {
        (Pattern::Term(term), other) => {
            if let Some(name) = term.name() {
                asked.push((name, Asked::Of(other.clone())));
            }
        }
        (Pattern::Map(this), Pattern::Map(other)) => entries_asked(this, other, asked),
        (Pattern::List(this), Pattern::List(other))
            if this.kind() == other.kind()
                && this.run().is_some() == other.run().is_some()
                && this.items().len() == other.items().len()
                && this.after().len() == other.after().len() =>
        {
            let items = this.items().iter().zip(other.items());
            for (item, other_item) in items.chain(this.after().iter().zip(other.after())) {
                note(item, other_item, asked);
            }
            if let Some(each) = this.each() {
                note(each, &run_item(other), asked);
            }
        }
        (this, Pattern::Term(Term::Constant(value))) => {
            let mut row = Match::new();
            match loose(this).take_apart(value, &mut row) {
                Ok(true) => asked.extend(this.variables().into_iter().map(|name| {
                    let held = row.value_of(name).cloned();
                    let held = held.map(|held| Asked::Of(Pattern::Term(Term::Constant(held))));
                    (name, held.unwrap_or(Asked::Untold))
                })),
                _ => untold(this, asked),
            }
        }
        _ => untold(this, asked),
    }
}

/// Note the variables of `pattern` as asked nothing that can be told.
fn untold<'a>(pattern: &'a Pattern, asked: &mut Vec<(&'a str, Asked)>) {
    let names = pattern.variables().into_iter();
    asked.extend(names.map(|name| (name, Asked::Untold)));
}

/// The parts a member may be in both of, two and two, by their places.
type Crossed = Vec<(usize, usize)>;

impl SetPattern {
    /// The pattern of a set parted into `parts`. Refuses two parts
    /// written alike ([`SetPatternError`]). Two that each say more than
    /// the other under some key of a map are accepted, and a member that
    /// fits both is in both.
    ///
    /// The parts are kept in an order of the pattern's own, so the
    /// pattern is the same in whatever order they are given.
    pub fn new(parts: impl IntoIterator<Item = SetPart>) -> Result<Self, SetPatternError> {
        let parts: Vec<SetPart> = parts.into_iter().collect();
        // A part written without `...` is a member written out.
        if let Some(part) = parts
            .iter()
            .find(|part| !part.run && !part.pattern.is_constant())
        {
            return Err(SetPatternError::VariablePart {
                part: part.said().into(),
            });
        }
        let (ordered, crossed) =
            Self::arrange(&parts, true).map_err(|unordered| unordered.among(&parts))?;
        let mut slots: Vec<Option<SetPart>> = parts.into_iter().map(Some).collect();
        Ok(Self {
            parts: ordered
                .into_iter()
                .filter_map(|at| slots[at].take())
                .collect(),
            crossed,
            built: false,
        })
    }

    /// The set of what `parts` are: what a rule concludes or writes,
    /// and what an equality builds. Each part written alone is one
    /// member, the value it is under a row, and each run the members of
    /// the set or the list its variable holds there, or its pattern
    /// built once for each place of the lists its variables hold.
    ///
    /// It parts nothing, so no part is checked against another: `#{?a,
    /// ?b}` is the set of the two, of one member where they are one
    /// value. Matched against a value, it is that value where every
    /// variable of it is bound, and binds nothing.
    ///
    /// The parts are kept by how each is written ([`key`]), so the set
    /// is the same in whatever order they are given.
    pub fn of(parts: impl IntoIterator<Item = SetPart>) -> Self {
        let mut parts: Vec<SetPart> = parts.into_iter().collect();
        parts.sort_by_cached_key(|part| (key(&part.pattern, Names::Named), part.run));
        parts.dedup();
        Self {
            parts,
            crossed: Vec::new(),
            built: true,
        }
    }

    /// The variables this set takes members into after `...`. `None` where it
    /// takes none into one, where it asks more of them than that, and where it
    /// takes nothing apart ([`is_built`](Self::is_built)).
    pub(crate) fn gathered(&self) -> Option<Vec<&str>> {
        if self.built {
            return None;
        }
        let runs = self.parts.iter().filter(|part| part.run);
        let names: Option<Vec<&str>> = runs
            .map(|part| part.pattern.as_term().and_then(Term::name))
            .collect();
        names.filter(|names| !names.is_empty())
    }

    /// Whether this is the set of what its parts are
    /// ([`SetPattern::of`]), where a set pattern parts a set.
    pub fn is_built(&self) -> bool {
        self.built
    }

    /// The order a set pattern keeps `parts` in, as the place of each
    /// among them: a member is in the first part, in that order, it
    /// fits. Two parts that can hold one member with neither the more
    /// specific have no order ([`Unordered`]).
    ///
    /// This is stricter than [`SetPattern::new`], for a caller that puts
    /// each member in one part: a rule about syntax, whose records are
    /// closed. Two parts that `new` puts one member in both of have no
    /// order here, unless a part of its own takes the members that fit
    /// both.
    pub fn order(parts: &[SetPart]) -> Result<Vec<usize>, Unordered> {
        Self::arrange(parts, false).map(|(ordered, _)| ordered)
    }

    /// The order of `parts`, and which of them, by their places in that
    /// order, are [`Specificity::Crossed`]. Two that are, and that no
    /// part of its own tells apart, are refused where a member may not
    /// be in both (`shared` is false).
    fn arrange(parts: &[SetPart], shared: bool) -> Result<(Vec<usize>, Crossed), Unordered> {
        let count = parts.len();
        let mut crossed: Crossed = Vec::new();
        // `above[this][other]`: `this` takes a member before `other`.
        let mut above = vec![vec![false; count]; count];
        for this in 0..count {
            for other in this + 1..count {
                let (first, second) = (&parts[this], &parts[other]);
                let told = first.pattern.specificity(&second.pattern);
                if told == Specificity::Crossed {
                    crossed.push((this, other));
                }
                match told {
                    Specificity::More => above[this][other] = true,
                    Specificity::Less => above[other][this] = true,
                    Specificity::Apart => {}
                    // A member that fits both is in both. Only a run is
                    // crossed with another: a part written alone is a
                    // constant.
                    Specificity::Crossed if shared => {}
                    // Two maps that each take other entries hold one
                    // member where it has the entries of both. A part
                    // written for exactly those members, another part
                    // than the two and more specific than each, takes
                    // them, so no member is left that fits the two.
                    Specificity::Level | Specificity::Crossed => {
                        let both = overlap(&first.pattern, &second.pattern);
                        let told = both.as_ref().is_some_and(|both| {
                            parts.iter().enumerate().any(|(at, part)| {
                                at != this
                                    && at != other
                                    && telling(&part.pattern) == *both
                                    && part.pattern.specificity(&first.pattern) == Specificity::More
                                    && part.pattern.specificity(&second.pattern)
                                        == Specificity::More
                            })
                        });
                        if told {
                            continue;
                        }
                        return Err(match (first.run, second.run) {
                            (true, false) => Unordered {
                                why: Why::PartAndRun,
                                first: other,
                                second: this,
                            },
                            (false, true) => Unordered {
                                why: Why::PartAndRun,
                                first: this,
                                second: other,
                            },
                            _ => Unordered {
                                why: Why::EqualSpecificity {
                                    // Where the map of both says no
                                    // more than either, writing it
                                    // tells nothing apart.
                                    maps: both.as_ref().is_some_and(|both| {
                                        both.specificity(&first.pattern) == Specificity::More
                                            && both.specificity(&second.pattern)
                                                == Specificity::More
                                    }),
                                },
                                first: this,
                                second: other,
                            },
                        });
                    }
                    Specificity::Unknown => {
                        return Err(Unordered {
                            why: Why::CannotTell,
                            first: this,
                            second: other,
                        });
                    }
                }
            }
        }
        // The next part is, of those no part left is above, the least
        // by its key ([`key`]): an order the names of variables and the
        // order of writing have no say in.
        let keys: Vec<(Vec<u8>, bool)> = parts
            .iter()
            .map(|part| (key(&part.pattern, Names::Unnamed), part.run))
            .collect();
        let mut left: Vec<usize> = (0..count).collect();
        let mut ordered = Vec::with_capacity(count);
        while !left.is_empty() {
            let next = left
                .iter()
                .copied()
                .filter(|this| !left.iter().any(|other| above[*other][*this]))
                .min_by(|this, other| keys[*this].cmp(&keys[*other]));
            let Some(next) = next else {
                // Each is below another: the parts are more specific
                // than one another in a circle.
                return Err(Unordered {
                    why: Why::CannotTell,
                    first: left[0],
                    second: left[1 % left.len()],
                });
            };
            left.retain(|part| *part != next);
            ordered.push(next);
        }
        let mut places = vec![0; count];
        for (place, at) in ordered.iter().enumerate() {
            places[*at] = place;
        }
        let mut crossed: Crossed = crossed
            .into_iter()
            .map(|(this, other)| (places[this], places[other]))
            .map(|(this, other)| (this.min(other), this.max(other)))
            .collect();
        crossed.sort_unstable();
        Ok((ordered, crossed))
    }

    /// The parts, in the pattern's own order: a more specific part
    /// before a less specific one it shares a member with.
    pub fn parts(&self) -> &[SetPart] {
        &self.parts
    }

    /// The parts, each with the number of its kind: what it is with no
    /// variable named. Two parts that differ only in what their variables
    /// are called are of one kind, and the numbers are the same under
    /// every naming.
    pub(super) fn kinds(&self) -> Vec<(usize, &SetPart)> {
        let unnamed = |part: &SetPart| {
            let holed = part.pattern.map_terms(&|term| match term.name() {
                Some(_) if term.is_optional() => {
                    Term::typed_var("", Kind::from(Primitive::ALL).optional())
                }
                Some(_) => Term::var(""),
                None => term.clone(),
            });
            (key(&holed, Names::Named), part.run)
        };
        let kinds: Vec<(Vec<u8>, bool)> = self.parts.iter().map(unnamed).collect();
        let mut distinct = kinds.clone();
        distinct.sort();
        distinct.dedup();
        kinds
            .iter()
            .zip(&self.parts)
            .map(|(kind, part)| (distinct.partition_point(|other| other < kind), part))
            .collect()
    }

    /// The parts written alone, each holding one member, in the
    /// pattern's order.
    pub fn ones(&self) -> impl Iterator<Item = &Pattern> {
        self.parts
            .iter()
            .filter(|part| !part.run)
            .map(|part| &part.pattern)
    }

    /// The runs, each holding every member that fits it, in the
    /// pattern's order.
    pub fn runs(&self) -> impl Iterator<Item = &Pattern> {
        self.parts
            .iter()
            .filter(|part| part.run)
            .map(|part| &part.pattern)
    }

    /// This pattern with every leaf replaced by what `f` gives for it.
    pub(super) fn map_terms(&self, f: &impl Fn(&Term<Any>) -> Term<Any>) -> SetPattern {
        let parts: Vec<SetPart> = self
            .parts
            .iter()
            .map(|part| SetPart {
                pattern: part.pattern.map_terms(f),
                run: part.run,
            })
            .collect();
        if self.built {
            return SetPattern::of(parts);
        }
        // Renaming and typing a variable move no part. What replaces a
        // variable by something else may, so the parts are put in order
        // again; parts that no longer make a pattern are kept as they
        // stand.
        SetPattern::new(parts.clone()).unwrap_or_else(|_| SetPattern {
            parts,
            crossed: self.crossed.clone(),
            built: false,
        })
    }

    /// The members each part holds of `members`, by part: each member
    /// in every part it fits that no other part it fits is more specific
    /// than. `None` where a member fits no part.
    ///
    /// Of two parts one member fits, the earlier is the more specific
    /// unless the two are crossed, so a part that is crossed with none
    /// ends the search.
    fn parted(
        &self,
        members: impl Iterator<Item = Value>,
    ) -> Result<Option<Vec<Vec<Value>>>, EvaluationError> {
        let fits: Vec<Pattern> = self.parts.iter().map(|part| loose(&part.pattern)).collect();
        let mut held: Vec<Vec<Value>> = self.parts.iter().map(|_| Vec::new()).collect();
        for member in members {
            // The parts the member fits, and of them those that hold it.
            let (mut fitted, mut holding) = (Vec::new(), Vec::new());
            for (at, fit) in fits.iter().enumerate() {
                if !fit.take_apart(&member, &mut Match::new())? {
                    continue;
                }
                if fitted
                    .iter()
                    .all(|before| self.crossed.contains(&(*before, at)))
                {
                    holding.push(at);
                }
                fitted.push(at);
                if !self.crossed.iter().any(|(before, _)| *before == at) {
                    break;
                }
            }
            let Some(last) = holding.pop() else {
                return Ok(None);
            };
            for at in holding {
                held[at].push(member.clone());
            }
            held[last].push(member);
        }
        Ok(Some(held))
    }

    /// Take the set `composite` apart by this pattern, binding its
    /// variables in `row`. `Ok(false)` where the set does not match.
    pub(super) fn take(
        &self,
        composite: &Composite,
        row: &mut Match,
    ) -> Result<bool, EvaluationError> {
        // The set of what its parts are is the value it builds, and
        // takes nothing apart: which member a variable of it would be
        // is nothing a set says.
        if self.built {
            let built = self
                .members(row, &mut Room::exactly(largest(false)))
                .ok()
                .and_then(|members| CompositeDraft::set(members).ok())
                .and_then(|draft| draft.build().ok());
            return Ok(built.is_some_and(|built| built == *composite));
        }
        // Every part written alone holds a member, so a set with fewer
        // is read no further.
        if composite.len() < self.ones().count() {
            return Ok(false);
        }
        let Some(held) = self.parted(composite.items())? else {
            return Ok(false);
        };
        for (part, members) in self.parts.iter().zip(held) {
            if !part.run {
                let [member] = members.as_slice() else {
                    return Ok(false);
                };
                if !part.pattern.take_apart(member, row)? {
                    return Ok(false);
                }
                continue;
            }
            match &part.pattern {
                Pattern::Term(Term::Variable { name: None, .. } | Term::Constant(_)) => {}
                Pattern::Term(run) => {
                    // Members read out of a set make a set.
                    let Ok(members) = Composite::set(members) else {
                        return Ok(false);
                    };
                    if !unify_leaf(run, &Value::Composite(members), row) {
                        return Ok(false);
                    }
                }
                each => {
                    if !each.every(members.into_iter(), row)? {
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    }

    /// The members this pattern is under `row`, not yet written, of
    /// parts that there is `room` for: no value where a variable of
    /// it has none there, or a run holds what is no set.
    pub(super) fn members(
        &self,
        row: &Match,
        room: &mut Room,
    ) -> Result<Vec<CompositePart>, Unmade> {
        let mut members = Vec::with_capacity(self.parts.len());
        for part in &self.parts {
            if !part.run {
                members.push(part.pattern.draft(row, room)?);
                continue;
            }
            match &part.pattern {
                Pattern::Term(run) => {
                    let Value::Composite(others) = Pattern::leaf_within(run, row, room)? else {
                        return Err(Unmade::NoValue);
                    };
                    // What a set pattern takes of a set is a set. The
                    // set of what its parts are also holds the items of
                    // a tuple, which is what a run of a pattern binds.
                    let held = others.is_set() || (self.built && !others.is_map());
                    if !held {
                        return Err(Unmade::NoValue);
                    }
                    members.extend(others.items().map(CompositePart::Value));
                }
                each => members.extend(each.repeated(row, room)?),
            }
        }
        Ok(members)
    }

    /// Whether every leaf of this pattern has a value under `row`.
    pub(super) fn built_by(&self, row: &Match) -> bool {
        self.parts
            .iter()
            .all(|part| match (&part.pattern, part.run) {
                (pattern, false) => pattern.built_by(row),
                (Pattern::Term(run), true) => Pattern::Term(run.clone()).built_by(row),
                (each, true) => {
                    let names = each.variables();
                    !names.is_empty() && names.into_iter().all(|name| row.value_of(name).is_some())
                }
            })
    }

    /// Whether a run of this pattern, or of a pattern inside it, names
    /// no variable: no row says how many members it is.
    pub(super) fn unsized_run(&self) -> bool {
        self.parts.iter().any(|part| {
            part.pattern.unsized_run() || (part.run && part.pattern.variables().is_empty())
        })
    }
}

/// `pattern` as a member is asked to fit it: no variable typed, since
/// the type a variable declares is compared after a set is parted, and
/// a member of a map that may be absent still one that may.
fn loose(pattern: &Pattern) -> Pattern {
    pattern.map_terms(&|term| match term.name() {
        Some(name) if term.is_optional() => {
            Term::typed_var(name, Kind::from(Primitive::ALL).optional())
        }
        Some(name) => Term::var(name),
        None if term.is_variable() => Term::blank(),
        None => term.clone(),
    })
}

/// How a variable is written in a part's [`key`].
#[derive(Clone, Copy)]
pub(super) enum Names {
    /// By the place it is first written at in the part, so two parts
    /// that differ only in what their variables are called have one
    /// key.
    Unnamed,
    /// By its name.
    Named,
}

/// What a part of a set pattern is ordered by among parts that have no
/// order between them: bytes that say how `pattern` is written.
///
/// The key is part of the format. The order of the parts is what a
/// rule's body stores and what its reference is made of, so a key that
/// moved would give one rule two entities. It is made of nothing but
/// what is written here and the reference of a constant, which is the
/// value's identity wherever it is stored:
///
/// | part | key |
/// |---|---|
/// | a constant | `1`, the 32 bytes of the value's reference |
/// | a blank | `2` |
/// | a variable | `3`, or `4` where it may be absent, then its place as four bytes, big end first (its name's length so, and its name, where named) |
/// | a map | `5`, how many entries, each its key's reference and its part's key, then `0` or `1` and what takes the rest |
/// | a list | `6`, how many items and each, then `0`, `1` and what takes the run or `2` and the pattern each item of it matches, then how many last items and each |
/// | a set | `7`, or `8` for the set of what its parts are, how many parts, each `0` or `1` for a run and its key |
///
/// A count is four bytes, big end first. The type a variable declares
/// is not written: it is not read where two parts are told apart.
pub(super) fn key(pattern: &Pattern, names: Names) -> Vec<u8> {
    fn count(many: usize, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&u32::try_from(many).unwrap_or(u32::MAX).to_be_bytes());
    }
    fn leaf(term: &Term<Any>, known: &[&str], names: Names, bytes: &mut Vec<u8>) {
        match (term, term.name()) {
            (Term::Constant(value), _) => {
                bytes.push(1);
                bytes.extend_from_slice(value.reference().as_bytes());
            }
            (_, None) => bytes.push(2),
            (_, Some(name)) => {
                bytes.push(match term.is_optional() {
                    false => 3,
                    true => 4,
                });
                match names {
                    Names::Unnamed => count(
                        known
                            .iter()
                            .position(|known| *known == name)
                            .unwrap_or_default(),
                        bytes,
                    ),
                    Names::Named => {
                        count(name.len(), bytes);
                        bytes.extend_from_slice(name.as_bytes());
                    }
                }
            }
        }
    }
    fn write(pattern: &Pattern, known: &[&str], names: Names, bytes: &mut Vec<u8>) {
        match pattern {
            Pattern::Term(term) => leaf(term, known, names, bytes),
            Pattern::Map(map) => {
                bytes.push(5);
                count(map.entries().len(), bytes);
                for (key, part) in map.entries() {
                    bytes.extend_from_slice(key.reference().as_bytes());
                    write(part, known, names, bytes);
                }
                match map.rest() {
                    None => bytes.push(0),
                    Some(rest) => {
                        bytes.push(1);
                        leaf(rest, known, names, bytes);
                    }
                }
            }
            Pattern::List(list) => {
                bytes.push(match list.is_tuple() {
                    true => 6,
                    false => 9,
                });
                count(list.items().len(), bytes);
                for item in list.items() {
                    write(item, known, names, bytes);
                }
                match (list.each(), list.run()) {
                    (Some(each), _) => {
                        bytes.push(2);
                        write(each, known, names, bytes);
                    }
                    (None, Some(run)) => {
                        bytes.push(1);
                        leaf(run, known, names, bytes);
                    }
                    (None, None) => bytes.push(0),
                }
                count(list.after().len(), bytes);
                for item in list.after() {
                    write(item, known, names, bytes);
                }
            }
            Pattern::Set(set) => {
                bytes.push(match set.built {
                    false => 7,
                    true => 8,
                });
                count(set.parts.len(), bytes);
                for part in &set.parts {
                    bytes.push(u8::from(part.run));
                    write(&part.pattern, known, names, bytes);
                }
            }
        }
    }
    let known = pattern.variables();
    let mut bytes = Vec::new();
    write(pattern, &known, names, &mut bytes);
    bytes
}

/// What fits both of two map patterns that each take other entries: the
/// map of the entries of both, written as [`telling`] writes a pattern.
/// The two may stand at one place inside two lists of exactly their
/// items that are otherwise written alike, which is how a pattern over
/// forms is written for the engine. `None` for other patterns, and
/// where the two name one key and say something of what it holds.
fn overlap(this: &Pattern, other: &Pattern) -> Option<Pattern> {
    let apart = |pattern: &Pattern, side: &str| {
        telling(pattern).map_terms(&|term| match term.name() {
            Some(name) if term.is_optional() => Term::typed_var(
                format!("{side}{name}"),
                Kind::from(Primitive::ALL).optional(),
            ),
            Some(name) => Term::var(format!("{side}{name}")),
            None => term.clone(),
        })
    };
    let both = both(&apart(this, "this"), &apart(other, "other"))?;
    Some(telling(&both))
}

/// The pattern of what fits both `this` and `other`, where they differ
/// in maps that each take other entries ([`overlap`]).
fn both(this: &Pattern, other: &Pattern) -> Option<Pattern> {
    match (this, other) {
        (Pattern::Map(this), Pattern::Map(other)) => {
            this.rest()?;
            other.rest()?;
            let anything = |part: &Pattern| matches!(part, Pattern::Term(term) if term.is_blank());
            let mut entries: Vec<(Value, Pattern)> = this.entries().to_vec();
            for (key, part) in other.entries() {
                match this.entries().iter().find(|(named, _)| named == key) {
                    Some((_, shared)) if anything(shared) && anything(part) => {}
                    Some(_) => return None,
                    None => entries.push((key.clone(), part.clone())),
                }
            }
            Some(Pattern::Map(
                super::MapPattern::new(entries)
                    .ok()?
                    .with_rest(Term::blank()),
            ))
        }
        (Pattern::List(this), Pattern::List(other)) => {
            if this.kind() != other.kind()
                || this.run().is_some()
                || other.run().is_some()
                || this.items().len() != other.items().len()
            {
                return None;
            }
            let mut differ = false;
            let mut items = Vec::with_capacity(this.items().len());
            for (item, other_item) in this.items().iter().zip(other.items()) {
                if item == other_item {
                    items.push(item.clone());
                } else {
                    differ = true;
                    items.push(both(item, other_item)?);
                }
            }
            differ.then(|| {
                Pattern::List(match this.is_tuple() {
                    true => super::ListPattern::tuple(items),
                    false => super::ListPattern::new(items),
                })
            })
        }
        _ => None,
    }
}

/// The pattern members are told by where a set or a list is parted by
/// one ([`parted`]): `pattern` as it is written whatever its variables
/// are called. A variable written once says nothing a blank does not,
/// and is one; a variable written again, and a member of a map that may
/// be absent, is called by the place it is first written at.
pub(crate) fn telling(pattern: &Pattern) -> Pattern {
    let mut written: Vec<(&str, usize)> = Vec::new();
    for term in pattern.terms() {
        if let Some(name) = term.name() {
            // A member of a map that may be absent says so of its key,
            // which a blank does not.
            let times = 1 + usize::from(term.is_optional());
            match written.iter_mut().find(|(known, _)| *known == name) {
                Some((_, seen)) => *seen += times,
                None => written.push((name, times)),
            }
        }
    }
    let kept: Vec<&str> = written
        .iter()
        .filter(|(_, times)| *times > 1)
        .map(|(name, _)| *name)
        .collect();
    pattern.map_terms(&|term| match term.name() {
        Some(name) => match kept.iter().position(|known| *known == name) {
            Some(at) if term.is_optional() => {
                Term::typed_var(at.to_string(), Kind::from(Primitive::ALL).optional())
            }
            Some(at) => Term::var(at.to_string()),
            None => Term::blank(),
        },
        None if term.is_variable() => Term::blank(),
        None => term.clone(),
    })
}

/// The members of the tuple, the list or the set `source` that fit `by`, and the
/// others, each as a collection of the kind `source` is and, of a list,
/// in its order. Whether a member fits is asked of the member and the
/// pattern alone: a variable of the pattern takes any value, one
/// written twice the same value both times. `None` where the two
/// cannot be written as that kind.
pub(crate) fn parted(
    by: &Pattern,
    source: &Composite,
) -> Result<Option<(Value, Value)>, EvaluationError> {
    let (mut fitting, mut others) = (Vec::new(), Vec::new());
    for member in source.items() {
        match by.take_apart(&member, &mut Match::new())? {
            true => fitting.push(member),
            false => others.push(member),
        }
    }
    let collect = |members: Vec<Value>| match source.kind() {
        CompositeKind::Set => Composite::set(members),
        CompositeKind::List => Composite::list(members),
        CompositeKind::Tuple | CompositeKind::Map => Composite::tuple(members),
    };
    Ok(match (collect(fitting), collect(others)) {
        (Ok(fitting), Ok(others)) => Some((Value::Composite(fitting), Value::Composite(others))),
        _ => None,
    })
}
