//! What reads a relation whose value may be missing.
//!
//! A premise reads such a relation by `(option ?x)`, and gives its subject a
//! row either way, with the value or with none:
//!
//! ```clj
//! (concept :app/nick :the demo.app/nick :as (option text))
//! (select (?p :app/name ?name) (?p :app/nick (option ?nick)))
//! ```
//!
//! A member of a record that its claim types `(option …)` is read so too,
//! `(?p :app/card {:name ?name :nick (option ?nick)})`.
//!
//! A plain `?nick` there would skip whoever has none and not say so, so it is
//! refused, naming what to write. So that every place that may give nothing
//! says so, no claim is needed for the mark: `(option ?x)` reads a relation
//! claimed without it the same way. What says which value it asks for,
//! `"Ada"`, or asks for some value whatever it is, `_`, binds nothing that may
//! be missing, and is no such read; nor is a premise under `unless`, which
//! binds nothing at all.
//!
//! What a rule or an assertion writes says so too, and only of what a claim
//! says may be missing: `(option ?x)` under a relation, or under a member of
//! a record, that is claimed without it is refused ([`unfit`]).
//!
//! Since the premise gives every subject a row, it says nothing of which
//! subjects there are: another premise has to.

use std::collections::BTreeSet;

use super::claim::{Relations, Type};
use super::core::{Core, Kind};
use super::{fact_parts, listing, member, option, written_type};
use crate::Error;
use crate::syntax::{Syntax, unwritten};

/// The refusal of each of `premises`, all that must hold together, that
/// reads what may be missing as if it never were, with its place among them.
pub(crate) fn unsaid(premises: &[&Syntax], relations: &Relations) -> Vec<(usize, Error)> {
    let each = premises.iter().enumerate();
    each.flat_map(|(at, premise)| {
        let refused = unmarked(premise, relations).into_iter();
        refused.map(move |error| (at, error))
    })
    .collect()
}

/// The refusal of each of `premises` that reads what may be missing of a
/// subject nothing says, with its place among them. `bound` are other
/// parts of what is asked that give a variable a value. It is asked of
/// premises that are refused for nothing else, which says more of them.
///
/// What says a subject is any other premise that names it. An optional one
/// says its value, `(?p :app/pal (option ?q))` for `?q`, once its own subject
/// is said: two that name only each other's say nothing. A subject is asked
/// for, as by any premise that reads `?q` plainly, so a row with no `?q` is
/// left out.
///
/// One whose subject is what another refused one reads follows from that
/// one, and is not refused, unless that one follows from it too: of two that
/// name only each other's, each is, whatever else is refused.
pub(crate) fn unbound(premises: &[&Syntax], bound: &[&Syntax]) -> Vec<(usize, Error)> {
    let mut said: Vec<String> = Vec::new();
    bound.iter().for_each(|node| node.variables(&mut said));
    let mut left = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        match fact_parts(premise) {
            Some((Some(subject), _, value)) if option(&value).is_some() => {
                left.push((at, subject, value));
            }
            _ => premise.variables(&mut said),
        }
    }
    loop {
        let before = left.len();
        left.retain(|(_, subject, value)| {
            let unsaid = match subject {
                Syntax::Variable(name) => !unwritten(name) && !said.contains(name),
                // `_` is an entity of its own, which nothing else can name.
                subject => **subject == Syntax::Blank,
            };
            if !unsaid {
                value.variables(&mut said);
            }
            unsaid
        });
        if left.len() == before {
            break;
        }
    }
    // Those whose value names the subject of `one`, those that say theirs,
    // and so on: what `one` follows from.
    let sources = |one: usize| {
        let mut from = BTreeSet::new();
        let mut open = vec![one];
        while let Some(at) = open.pop() {
            let Syntax::Variable(name) = left[at].1 else {
                continue;
            };
            for (other, (_, _, value)) in left.iter().enumerate() {
                let mut read = Vec::new();
                value.variables(&mut read);
                if read.contains(name) && from.insert(other) {
                    open.push(other);
                }
            }
        }
        from
    };
    let from: Vec<BTreeSet<usize>> = (0..left.len()).map(sources).collect();
    left.iter()
        .enumerate()
        .filter(|(at, _)| from[*at].iter().all(|source| from[*source].contains(at)))
        .map(|(_, read)| read)
        .map(|(at, subject, _)| {
            let error = Error::OnlyOptional(premises[*at].to_string(), subject.to_string());
            (*at, error)
        })
        .collect()
}

/// The refusal of `premise` where it reads into a plain variable a relation
/// claimed `(option …)`, and of each member of a record claimed so.
fn unmarked(premise: &Syntax, relations: &Relations) -> Vec<Error> {
    let Some((subject, relation, value)) = fact_parts(premise) else {
        return Vec::new();
    };
    let Some(label) = relation.as_label() else {
        return Vec::new();
    };
    let subject = subject.unwrap_or(&Syntax::Blank);
    let Ok(claim) = relations.fitting(label, subject, &value, false) else {
        return Vec::new();
    };
    // What is sent on the channel is a command, which is there or is not
    // read at all; a member of its record may be missing all the same.
    if claim.optional() && !claim.in_channel() && plain(&value).is_some() {
        let refused = refused(premise, label, &value, claim.value());
        return refused.into_iter().collect();
    }
    // What a concept no claim is written for may leave out is found from its
    // definitions, and one that arrives later may leave out more: nobody
    // said it, and a reader accepted before is accepted after.
    if claim.concept {
        return Vec::new();
    }
    unmarked_members(premise, &value, claim.value())
}

/// The refusal of `premise` for each member of the record `written` that it
/// reads into a plain variable, where `kind` says that the member may be
/// missing. A member is never a record itself, nor is an entry of a
/// keyed collection, so there is one level to look at.
fn unmarked_members(premise: &Syntax, written: &Syntax, kind: &Type) -> Vec<Error> {
    let (Syntax::Map(entries), Type::Record(members)) = (option(written).unwrap_or(written), kind)
    else {
        return Vec::new();
    };
    let refused = entries.iter().filter_map(|(key, value)| {
        let key = member(key)?;
        let (_, field) = members.iter().find(|(name, _)| name == key)?;
        let missing = field.optional && plain(value).is_some();
        missing.then(|| refused(premise, key, value, &field.kind))?
    });
    refused.collect()
}

/// The name of the variable that `value` is, typed or not. One the notation
/// made is no word of the author's.
fn plain(value: &Syntax) -> Option<&str> {
    let term = match (listing(value), written_type(value)) {
        (Some((_, term)), _) | (None, Some((_, term))) => term,
        (None, None) => value,
    };
    match term {
        Syntax::Variable(name) if !unwritten(name) => Some(name),
        _ => None,
    }
}

/// The refusal of `premise`, which reads `value` under `key` as if it were
/// always there, where its claim types it `(option KIND)`.
fn refused(premise: &Syntax, key: &str, value: &Syntax, kind: &Type) -> Option<Error> {
    Some(Error::ReadUnmarked(Box::new(Unmarked {
        premise: premise.to_string(),
        relation: format!(":{key}"),
        value: value.to_string(),
        variable: format!("?{}", plain(value)?),
        claim: super::apply("option", vec![kind.form()]).to_string(),
        kind: kind.word().map(str::to_string),
    })))
}

/// The refusal of each fact `core` writes that gives `(option …)` to what
/// its claim says always has a value, with its place among those asserted.
/// A relation of many values may have none, whatever its claim types them. A
/// rule that derives says it of its own conclusion, and is
/// none of this.
pub(crate) fn unfit(core: &Core, relations: &Relations) -> Vec<(usize, Error)> {
    if core.kind == Kind::Deduce {
        return Vec::new();
    }
    let written = core.assert.iter().enumerate();
    let refused = written.filter_map(|(at, written)| {
        let (subject, relation, value) = fact_parts(&written.form)?;
        let label = relation.as_label()?;
        let subject = subject.unwrap_or(&Syntax::Blank);
        let claim = relations.fitting(label, subject, &value, false).ok()?;
        if let Some(held) = option(&value) {
            let fits = claim.optional() || claim.starred();
            return (!fits).then(|| (at, always_there(label, held, claim.value())));
        }
        Some((at, unfit_member(&value, claim.value())?))
    });
    refused.collect()
}

/// The refusal of each fact `core` concludes or writes whose value holds a
/// tuple with a part that may be missing, with its place among those
/// asserted. An element of a page is no such tuple: it is left out where what
/// it shows is missing, and the page shows as much.
pub(crate) fn untold_parts(core: &Core) -> Vec<(usize, Error)> {
    let premises: Vec<&Syntax> = core.when.iter().map(|member| &member.form).collect();
    let may_be_missing = missing(&premises);
    if may_be_missing.is_empty() {
        return Vec::new();
    }
    let written = core.assert.iter().enumerate();
    let refused = written.filter_map(|(at, written)| {
        let (_, _, value) = fact_parts(&written.form)?;
        Some((at, untold_part(&value, &may_be_missing)?))
    });
    refused.collect()
}

/// The variables that `premises`, all of which hold together, read only
/// where they may be missing. One that any of them needs is there. A
/// `coalesce` needs none of its source, and an `=` of two variables neither:
/// what may be missing of one may be of the other.
fn missing(premises: &[&Syntax]) -> BTreeSet<String> {
    fn marked(tree: &Syntax, into: &mut Vec<String>) {
        match tree {
            _ if option(tree).is_some() => tree.variables(into),
            Syntax::Application(_, operand) => {
                let held = operand.items.iter().chain(operand.terms.values());
                held.for_each(|held| marked(held, into));
            }
            Syntax::Map(entries) => entries.iter().for_each(|(_, held)| marked(held, into)),
            Syntax::Tuple(items) => items.iter().for_each(|item| marked(item, into)),
            _ => {}
        }
    }
    let (mut optional, mut needed) = (BTreeSet::new(), BTreeSet::new());
    let ties: Vec<(&str, &str)> = premises
        .iter()
        .filter_map(|premise| super::resolve::tied_variables(premise))
        .collect();
    for premise in premises {
        if super::resolve::tied_variables(premise).is_some() {
            continue;
        }
        let (mut named, mut may) = (Vec::new(), Vec::new());
        premise.variables(&mut named);
        match super::resolve::coalesced(premise) {
            Some((source, _, _)) => source.variables(&mut may),
            None => {
                marked(premise, &mut may);
                optional.extend(may.iter().cloned());
            }
        }
        // One named plainly as well is needed.
        for name in may {
            if let Some(at) = named.iter().position(|named| *named == name) {
                named.remove(at);
            }
        }
        needed.extend(named);
    }
    for names in [&mut optional, &mut needed] {
        loop {
            let before = names.len();
            for (one, other) in &ties {
                if names.contains(*one) || names.contains(*other) {
                    names.extend([one.to_string(), other.to_string()]);
                }
            }
            if names.len() == before {
                break;
            }
        }
    }
    &optional - &needed
}

/// The refusal of the first tuple in `value` with a part of `missing`.
fn untold_part(value: &Syntax, missing: &BTreeSet<String>) -> Option<Error> {
    let part = |part: &Syntax| match option(part).unwrap_or(part) {
        Syntax::Variable(name) => missing.contains(name).then(|| name.clone()),
        _ => None,
    };
    match value {
        Syntax::Tuple(items) => {
            let is_element = items.first().and_then(Syntax::as_label).is_some();
            match items.iter().find_map(part) {
                Some(name) if !is_element => {
                    let members =
                        items
                            .iter()
                            .filter_map(|item| match option(item).unwrap_or(item) {
                                Syntax::Variable(name) if missing.contains(name) => {
                                    Some(format!(":{name} (option ?{name})"))
                                }
                                Syntax::Variable(name) => Some(format!(":{name} ?{name}")),
                                _ => None,
                            });
                    let members: Vec<String> = members.collect();
                    Some(Error::PartMissing(
                        value.to_string(),
                        format!("?{name}"),
                        format!("{{{}}}", members.join(" ")),
                    ))
                }
                _ => items.iter().find_map(|item| untold_part(item, missing)),
            }
        }
        Syntax::Map(entries) => entries
            .iter()
            .find_map(|(_, held)| untold_part(held, missing)),
        // A form as data is no tuple.
        Syntax::Application(..) if super::is_data(value) => None,
        Syntax::Application(_, operand) => operand
            .items
            .iter()
            .chain(operand.terms.values())
            .find_map(|held| untold_part(held, missing)),
        _ => None,
    }
}

/// The refusal of `core` where all it writes may be missing: it would write
/// nothing where it is, and says so of no row.
pub(crate) fn writes_nothing(core: &Core) -> Option<Error> {
    let written = |form: &Syntax| {
        let (_, _, value) = fact_parts(form)?;
        option(&value).cloned()
    };
    let first = core.assert.first()?;
    let held = written(&first.form)?;
    let all = core.assert.iter().all(|fact| written(&fact.form).is_some());
    (core.kind != Kind::Deduce && core.retract.is_empty() && all).then(|| {
        Error::Refused(format!(
            "{} is written only where {held} is there, and nothing else is written: keep the \
             rows that have it by a premise of its type, as in `(text {held})`, and write \
             `{held}`, or write beside it what is always there",
            first.form
        ))
    })
}

/// The refusal of the first member of the record `written` that is given
/// `(option …)` and typed by `kind` without it.
fn unfit_member(written: &Syntax, kind: &Type) -> Option<Error> {
    let (Syntax::Map(entries), Type::Record(members)) = (written, kind) else {
        return None;
    };
    entries.iter().find_map(|(key, value)| {
        let key = member(key)?;
        let (_, field) = members.iter().find(|(name, _)| name == key)?;
        match option(value) {
            Some(held) => (!field.optional).then(|| always_there(key, held, &field.kind)),
            None => unfit_member(value, &field.kind),
        }
    })
}

fn always_there(key: &str, held: &Syntax, kind: &Type) -> Error {
    Error::WritesOptional(
        format!(":{key} (option {held})"),
        kind.form().to_string(),
        held.to_string(),
    )
}

/// `core` with `(option VALUE)` written as the value, where it is one: what
/// a macro was given for a variable it marks. A variable that may be missing
/// stands marked.
pub(crate) fn present(core: &Core) -> Core {
    fn plain(value: &Syntax) -> Syntax {
        match (option(value), value) {
            (Some(Syntax::Variable(_) | Syntax::Blank), _) => value.clone(),
            (Some(held), _) if written_type(held).is_none() => plain(held),
            (None, Syntax::Map(entries)) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| (key.clone(), plain(value)))
                    .collect(),
            ),
            _ => value.clone(),
        }
    }
    let mut core = core.clone();
    if core.kind != Kind::Deduce {
        for written in &mut core.assert {
            if let Syntax::Application(_, operand) = &mut written.form {
                operand
                    .items
                    .iter_mut()
                    .for_each(|item| *item = plain(item));
            }
        }
    }
    core
}

/// What is said of a premise that reads as if it were always there what its
/// claim says may be missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unmarked {
    /// The premise, as written.
    pub premise: String,
    /// The relation or the member of a record, `:app/nick`.
    pub relation: String,
    /// The value, as written.
    pub value: String,
    /// The variable it binds, `?nick`.
    pub variable: String,
    /// The type its claim gives it, `(option text)`.
    pub claim: String,
    /// The word of the claim's type, where it is one a premise tests.
    pub kind: Option<String>,
}

impl std::fmt::Display for Unmarked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Unmarked {
            premise,
            relation,
            value,
            variable,
            claim,
            kind,
        } = self;
        write!(
            f,
            "{premise} reads {relation} as if it always had a value, and its concept types it \
             `{claim}`: write `(option {value})`, which gives a row with the value or with none"
        )?;
        match kind {
            Some(kind) => write!(
                f,
                ", and add the premise `({kind} {variable})` to keep only the rows with one"
            ),
            None => Ok(()),
        }
    }
}
