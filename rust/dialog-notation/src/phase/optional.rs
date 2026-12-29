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
//! A variable that only `(option ?x)` reads may hold nothing, so a record that
//! holds it says so as well, `{:name ?name :nick (option ?nick)}`: in what a
//! rule concludes, asserts, retracts or sends ([`unmarked_written`]), and in
//! one an equality builds. A plain `?nick` there is refused: it would leave
//! the member out, or send no command at all where the command needs it, and
//! not say so. One that another premise reads plainly is there in every row,
//! and stands plain.
//!
//! Since the premise gives every subject a row, it says nothing of which
//! subjects there are: another premise has to.

use std::collections::BTreeSet;

use super::claim::{Relations, Type};
use super::core::{Core, Kind};
use super::primitive::Fact;
use super::view::Bound;
use super::{fact_parts, formula_parts, is_data, listing, member, option, written_type};
use crate::Error;
use crate::syntax::{Syntax, unwritten};

/// The refusal of each of `premises`, all that must hold together, that
/// reads what may be missing as if it never were, with its place among them.
pub(crate) fn unsaid(premises: &[&Syntax], relations: &Relations) -> Vec<(usize, Error)> {
    let each = premises.iter().enumerate();
    let mut unsaid: Vec<(usize, Error)> = each
        .flat_map(|(at, premise)| {
            let refused = unmarked(premise, relations).into_iter();
            refused.map(move |error| (at, error))
        })
        .collect();
    unsaid.extend(unmarked_equal(premises, relations));
    unsaid
}

/// The refusal of each equality of `premises` between a variable and a
/// record written out that says of a member that may be missing as if it
/// never were: where it builds the record, one that holds a variable that
/// may hold nothing, and where it takes one apart, one that what the record
/// is read as types `(option …)`.
fn unmarked_equal(premises: &[&Syntax], relations: &Relations) -> Vec<(usize, Error)> {
    let records: Vec<(usize, &str, &Syntax)> = premises
        .iter()
        .enumerate()
        .filter_map(|(at, premise)| {
            record_equal(premise).map(|(whole, record)| (at, whole, record))
        })
        .collect();
    if records.is_empty() {
        return Vec::new();
    }
    let missing = missing(premises);
    let given = given(premises);
    let written: Vec<Syntax> = premises.iter().map(|premise| (*premise).clone()).collect();
    let types = super::view::types_written(&written, relations);
    let mut refused = Vec::new();
    for (at, whole, record) in records {
        let errors = match (builds(premises, &given, at), types.get(whole)) {
            (true, _) => omitted(premises[at], record, None, &missing),
            (false, Some(Bound::Typed(kind))) => unmarked_members(premises[at], record, kind),
            (false, _) => Vec::new(),
        };
        refused.extend(errors.into_iter().map(|error| (at, error)));
    }
    refused
}

/// The variable and the record of `premise`, an equality of the two,
/// `(?card = {:name ?name})`, whichever is written first.
fn record_equal(premise: &Syntax) -> Option<(&str, &Syntax)> {
    match formula_parts(premise)? {
        (Syntax::Variable(whole), "=", record @ Syntax::Map(_))
        | (record @ Syntax::Map(_), "=", Syntax::Variable(whole)) => Some((whole, record)),
        _ => None,
    }
}

/// Whether the premise at `at`, an equality of a variable and a record,
/// builds the record: no premise gives the variable a value ([`given`]), and
/// it names each member, as a pattern with `...` does not.
fn builds(premises: &[&Syntax], given: &BTreeSet<String>, at: usize) -> bool {
    let Some((whole, Syntax::Map(entries))) = record_equal(premises[at]) else {
        return false;
    };
    let rest = |(key, _): &(Syntax, Syntax)| matches!(key, Syntax::Reference(name) if name == crate::pattern::REST);
    !entries.iter().any(rest) && !given.contains(whole)
}

/// `name` and each variable that `ties` make one value with it.
fn tied<'a>(name: &'a str, ties: &[(&'a str, &'a str)]) -> BTreeSet<&'a str> {
    let mut same = BTreeSet::from([name]);
    loop {
        let before = same.len();
        for (one, other) in ties {
            if same.contains(one) || same.contains(other) {
                same.extend([*one, *other]);
            }
        }
        if same.len() == before {
            return same;
        }
    }
}

/// The variables that `premises` give a value from elsewhere: what a fact
/// holds, what a formula makes, what is tied to one of these, and what is taken
/// out of one. A record that an equality builds is given by none of these, nor
/// by a use of it, in another record or as what a formula is of.
fn given(premises: &[&Syntax]) -> BTreeSet<String> {
    let mut given = BTreeSet::new();
    let mut ties = Vec::new();
    let mut records: Vec<(&str, &Syntax)> = Vec::new();
    for premise in premises {
        let mut named = Vec::new();
        match formula_parts(premise) {
            _ if premise.applies() == Some("unless") => {}
            Some((Syntax::Variable(one), "=", Syntax::Variable(other))) => {
                ties.push((one.as_str(), other.as_str()));
            }
            Some((one, "=", other)) => match record_equal(premise) {
                Some((whole, record)) => records.push((whole, record)),
                None => {
                    one.variables(&mut named);
                    other.variables(&mut named);
                }
            },
            Some((_, "<" | ">" | "<=" | ">=" | "!=", _)) => {}
            Some((_, _, result)) => result.variables(&mut named),
            None if fact_parts(premise).is_some() => premise.variables(&mut named),
            None => {}
        }
        given.extend(named);
    }
    // Written as two records, a value is taken out of one of them.
    for (at, (whole, _)) in records.iter().enumerate() {
        let same = tied(whole, &ties);
        let mut others = records.iter().enumerate();
        if others.any(|(other, (named, _))| other != at && same.contains(named)) {
            given.insert(whole.to_string());
        }
    }
    loop {
        let mut more = Vec::new();
        for (one, other) in &ties {
            if given.contains(*one) || given.contains(*other) {
                more.extend([one.to_string(), other.to_string()]);
            }
        }
        for (whole, record) in &records {
            if given.contains(*whole) {
                record.variables(&mut more);
            }
        }
        let before = given.len();
        given.extend(more);
        if given.len() == before {
            return given;
        }
    }
}

/// The variables that may hold nothing where each of `premises` holds:
/// those that `(option ?x)` reads, and no other premise asks a value of.
/// The source of a `coalesce`, and a member of a record that is built, take
/// one that is missing, and an `unless` binds none.
fn missing(premises: &[&Syntax]) -> BTreeSet<String> {
    fn read(node: &Syntax, may: &mut Vec<String>, there: &mut Vec<String>) {
        if let Some(held) = option(node) {
            return held.variables(may);
        }
        match node {
            _ if is_data(node) => node.variables(there),
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                key.variables(there);
                read(value, may, there);
            }),
            Syntax::Tuple(items) => items.iter().for_each(|item| read(item, may, there)),
            Syntax::Application(operator, operand) => {
                operator.variables(there);
                let parts = operand.items.iter().chain(operand.terms.values());
                parts.for_each(|part| read(part, may, there));
            }
            _ => node.variables(there),
        }
    }
    let given = given(premises);
    let (mut may, mut there) = (Vec::new(), Vec::new());
    for (at, premise) in premises.iter().enumerate() {
        if premise.applies() == Some("unless") {
            continue;
        }
        match formula_parts(premise) {
            Some((Syntax::Map(entries), "coalesce", result)) => {
                result.variables(&mut there);
                let others = entries
                    .iter()
                    .filter(|(key, _)| member(key) != Some("source"));
                others.for_each(|(_, value)| value.variables(&mut there));
            }
            _ if builds(premises, &given, at) => {}
            _ => read(premise, &mut may, &mut there),
        }
    }
    may.retain(|name| !there.contains(name));
    may.into_iter().collect()
}

/// The refusal of each fact that `core` concludes, writes, retracts or sends
/// whose record holds in a plain variable what may be missing, with its place
/// among those asserted, `true`, or retracted.
pub(crate) fn unmarked_written(core: &Core, relations: &Relations) -> Vec<(bool, usize, Error)> {
    let premises: Vec<&Syntax> = core.when.iter().map(|member| &member.form).collect();
    let missing = missing(&premises);
    if missing.is_empty() {
        return Vec::new();
    }
    let mut refused = Vec::new();
    for (asserts, facts) in [(true, &core.assert), (false, &core.retract)] {
        for (at, fact) in facts.iter().enumerate() {
            let Some((subject, relation, value)) = fact_parts(&fact.form) else {
                continue;
            };
            let Some(label) = relation.as_label() else {
                continue;
            };
            let subject = subject.unwrap_or(&Syntax::Blank);
            let claim = relations.fitting(label, subject, &value, !asserts).ok();
            let errors = omitted(
                &fact.form,
                &value,
                claim.map(|claim| claim.value()),
                &missing,
            );
            refused.extend(errors.into_iter().map(|error| (asserts, at, error)));
        }
    }
    refused
}

/// The refusal of `form` for each member of the record `written`, or of one
/// within it, that holds one of `missing` in a plain variable. `kind` is what the record is typed.
fn omitted(
    form: &Syntax,
    written: &Syntax,
    kind: Option<&Type>,
    missing: &BTreeSet<String>,
) -> Vec<Error> {
    let Syntax::Map(entries) = written else {
        return Vec::new();
    };
    let members = match kind {
        Some(Type::Record(members)) => members.as_slice(),
        _ => &[],
    };
    let refused = entries.iter().filter_map(|(key, value)| {
        let key = member(key)?;
        let field = members.iter().find(|(named, _)| named == key);
        let field = field.map(|(_, field)| field);
        if let Syntax::Map(_) = value {
            return Some(omitted(
                form,
                value,
                field.map(|field| &field.kind),
                missing,
            ));
        }
        let name = plain(value).filter(|name| missing.contains(*name))?;
        Some(vec![Error::WritesUnmarked(Box::new(Omitted {
            form: form.to_string(),
            member: format!(":{key}"),
            value: value.to_string(),
            variable: format!("?{name}"),
            kind: field
                .and_then(|field| field.kind.word())
                .map(str::to_string),
            needed: field
                .filter(|field| !field.optional)
                .map(|field| super::apply("option", vec![field.kind.form()]).to_string()),
        }))])
    });
    refused.flatten().collect()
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
///
/// An entry of a keyed collection, `(_ :app/note* {"a" (option ?t)})`, is a
/// relation of its own and is read as one. So is a fact in its primitive
/// form, `(_ claim-one {:the :app/nick :of ?p :is (option ?n)})`.
pub(crate) fn unbound(
    premises: &[&Syntax],
    bound: &[&Syntax],
    relations: &Relations,
) -> Vec<(usize, Error)> {
    let mut said: Vec<String> = Vec::new();
    bound.iter().for_each(|node| node.variables(&mut said));
    let mut left = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        if let Some((subject, value)) = optional_claim(premise) {
            left.push((at, subject, value.clone()));
            continue;
        }
        match fact_parts(premise) {
            Some((Some(subject), relation, value))
                if option(&value).is_some()
                    || optional_entries(subject, relation, &value, relations) =>
            {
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

/// The entity and the value of a fact in its primitive form whose value may
/// be missing, `(_ claim-one {:the :app/nick :of ?p :is (option ?n)})`.
fn optional_claim(premise: &Syntax) -> Option<(&Syntax, &Syntax)> {
    Fact::read(premise).ok()??;
    let [_, Syntax::Map(entries)] = premise.operand()?.items.as_slice() else {
        return None;
    };
    let get = |name: &str| {
        let mut said = entries.iter().filter(|(key, _)| member(key) == Some(name));
        said.next().map(|(_, value)| value)
    };
    let value = get("is")?;
    option(value)?;
    Some((get("of")?, value))
}

/// Whether `value` asks of a keyed collection only entries that may be
/// missing, `{"a" (option ?t)}`. A record that asks only such members of its
/// own is no such read: the record itself has to be there.
fn optional_entries(
    subject: &Syntax,
    relation: &Syntax,
    value: &Syntax,
    relations: &Relations,
) -> bool {
    let (Syntax::Map(entries), Some(label)) = (value, relation.as_label()) else {
        return false;
    };
    !entries.is_empty()
        && entries.iter().all(|(_, value)| option(value).is_some())
        && relations
            .fitting(label, subject, value, false)
            .is_ok_and(|claim| matches!(claim.value(), Type::Keyed { .. }))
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

/// What is said of a record that holds in a plain variable what may be
/// missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Omitted {
    /// The fact or the premise that holds the record, as written.
    pub form: String,
    /// The member, `:nick`.
    pub member: String,
    /// The value, as written.
    pub value: String,
    /// The variable it holds, `?nick`.
    pub variable: String,
    /// The word of the member's type, where it is one a premise tests.
    pub kind: Option<String>,
    /// Where the member is one that has to be there, what would type it
    /// otherwise, `(option text)`.
    pub needed: Option<String>,
}

impl std::fmt::Display for Omitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Omitted {
            form,
            member,
            value,
            variable,
            kind,
            needed,
        } = self;
        let keep = kind.as_ref().map(|kind| {
            format!("add the premise `({kind} {variable})` to keep only the rows with one")
        });
        match needed {
            None => {
                write!(
                    f,
                    "{form} gives {member} as if {variable} always had a value, and only an \
                     `(option …)` reads it: write `{member} (option {value})`, which leaves \
                     {member} out where there is none"
                )?;
                keep.map_or(Ok(()), |keep| write!(f, ", or {keep}"))
            }
            Some(optional) => {
                write!(
                    f,
                    "{form} needs {member}, and {variable} may have no value, since only an \
                     `(option …)` reads it: "
                )?;
                if let Some(keep) = keep {
                    write!(f, "{keep}, or ")?;
                }
                write!(
                    f,
                    "declare {member} as `{optional}` and write `{member} (option {value})`"
                )
            }
        }
    }
}
