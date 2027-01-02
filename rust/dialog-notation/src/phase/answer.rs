//! A select that says what an answer is: `(select HEAD premise…)`, where the
//! head is a record or a list, filled in for each answer.
//!
//! ```clj
//! (select {:item ?item :tags (count ?tag)}
//!   (?item :grocery/name _)
//!   (?item :grocery/tag* ?tag))
//! ; {:item item:2 :tags 1}
//! ```
//!
//! It is a rule asked once and not kept, and its head is what a rule's is:
//! the premises bind its variables, it may hold constants, and equal answers
//! are one. The rows of the premises give a value for each variable the head
//! holds ([`row`]), and the head is filled from those ([`filled`]).
//!
//! The one thing a rule says and a select does not is a subject. A rule
//! gathers the values of its subject; a head gathers, as Datomic's `:find`
//! does, for each combination of the variables it holds outside a gather
//! ([`lift`]).
//!
//! A fact stands alone, `(select (?item :grocery/name ?name))`, and answers
//! facts. One with premises after it is refused, showing the record to write
//! ([`headless`]).

use std::collections::BTreeSet;

use dialog_corpus::Value;

use crate::Error;
use crate::syntax::{ASK, Parameters, Syntax};
use crate::view::shape::ShapeError;
use crate::view::shape::branches::{Branches, Names, Premises, rooting};
use crate::written::Segment;

use super::claim::Relations;
use super::fold::{Named, names, names_a_gather, shows_in};
use super::{Refusal, apply, apply_parts, fact_parts, is_fact, keyword, option, set, wrapped};

/// The words a head gathers by.
const GATHERS: [&str; 5] = ["count", "distinct", "max", "min", crate::primitive::LIST];

/// The field the rows of a select's premises are read as ([`row`]).
const ROW_FIELD: &str = "is";

/// The head of the select `tree` and its premises, where its first part is a
/// record or a list.
pub(crate) fn head(tree: &Syntax) -> Option<(&Syntax, &[Syntax])> {
    if tree.applies() != Some(ASK) {
        return None;
    }
    let (first, premises) = tree.operand()?.items.split_first()?;
    let shaped = match first {
        Syntax::Map(_) => !crate::select::is_set(first),
        Syntax::Tuple(_) => true,
        _ => false,
    };
    shaped.then_some((first, premises))
}

/// Whether the head of the select `tree` gathers over the rows of its
/// premises, `(count ?t)` or a spread of rows.
#[cfg(feature = "repository")]
pub(crate) fn gathers(tree: &Syntax) -> bool {
    let read = crate::view::shape::spread::written(tree).ok().flatten();
    let gathers = |(head, _): (&Syntax, &[Syntax])| !gathered(head).1.is_empty();
    head(read.as_ref().unwrap_or(tree)).is_some_and(gathers)
}

/// The refusal of the select `tree` whose first part is no head and has
/// premises after it: it shows the record to write in its place.
pub(crate) fn headless(tree: &Syntax) -> Option<Error> {
    if tree.applies() != Some(ASK) || head(tree).is_some() {
        return None;
    }
    let operand = tree.operand()?;
    // `(select {:name ?name})`, a form applied to a record.
    if operand.items.is_empty() && !operand.terms.is_empty() {
        let members = operand.terms.iter();
        let members = members.map(|(name, value)| (keyword(name), value.clone()));
        return Some(asks_nothing(&Syntax::Map(members.collect())));
    }
    let (first, rest) = operand.items.split_first()?;
    if crate::select::is_set(first) {
        return Some(Error::Refused(format!(
            "a select says what one answer is, a record or a list, and {first} is a set: write \
             `{{:name ?name}}` or `[?name]`, or gather the values of all rows, \
             `{{:names (distinct ?name)}}`"
        )));
    }
    if rest.is_empty() || !(is_fact(first) || resolves(first)) {
        return None;
    }
    let premises = |all: &[Syntax]| all.iter().map(Syntax::to_string).collect::<Vec<_>>();
    // `(?t :out/most (max ?v))` over premises that bind `?v` said what to
    // gather, and read nothing.
    let folded = fact_parts(first).and_then(|(subject, relation, value)| {
        let (_, gathers) = gathered(&value);
        let over: Vec<&str> = (gathers.iter())
            .filter_map(|(word, part)| match wrapped(part, word)? {
                Syntax::Variable(name) => Some(name.as_str()),
                _ => None,
            })
            .collect();
        let bound = |name: &String| rest.iter().any(|premise| binds(premise, name));
        if gathers.is_empty() || !self::named(&value).iter().all(bound) {
            return None;
        }
        let named = relation.as_label()?.rsplit('/').next()?;
        let named = named.trim_end_matches('*').to_string();
        // It is of all of them, and not of one ([`check`]).
        let subject = subject.filter(|subject| match subject {
            Syntax::Variable(name) => !over.contains(&name.as_str()),
            _ => false,
        });
        // Nothing is the greatest of none, so it is read where it is there.
        let mut rest = rest.to_vec();
        for (word, part) in &gathers {
            if matches!(*word, "max" | "min")
                && let Some(Syntax::Variable(over)) = wrapped(part, word)
            {
                rest = rest.iter().map(|premise| present(premise, over)).collect();
            }
        }
        Some((subject.cloned(), named, value, premises(&rest)))
    });
    let (head, premises) = match folded {
        Some((subject, named, gather, premises)) => {
            let subject = subject.and_then(member);
            let gather = (keyword(&named), gather);
            let head = match subject {
                // A record says a key once.
                Some((key, subject)) if key == gather.0 => Syntax::Tuple(vec![subject, gather.1]),
                subject => Syntax::Map(subject.into_iter().chain([gather]).collect()),
            };
            (head, premises)
        }
        None => (shown(first, rest), premises(&operand.items)),
    };
    Some(Error::Conditioned(
        first.to_string(),
        format!("(select {head} {})", premises.join(" ")),
    ))
}

/// The refusal of `form`, a select a rule about syntax wrote for the form it
/// was given, where it is [`headless`]. One stored before a select had a head
/// still writes it, and who uses the rule didn't write the select.
#[cfg(feature = "repository")]
pub(crate) fn written_headless(form: &Syntax) -> Option<Error> {
    headless(form)?;
    let mut plain = |part: &Syntax| match part {
        Syntax::Variable(name) => Some(Syntax::Variable(untagged(name))),
        _ => None,
    };
    let Some(Error::Conditioned(fact, select)) = headless(&changed(form, &mut plain)) else {
        return headless(form);
    };
    Some(Error::Refused(format!(
        "the rule about syntax for this form writes a select of a fact, {fact}, with conditions \
         after it, and a select says first what each answer is. Define that rule again, with \
         `{select}` in its place"
    )))
}

/// The variable `name` without the tag that sets an expansion's own variables
/// apart, `?due-1f0c55a2b9e4`. A stored rule numbers its variables, and one is
/// said as `?x3`.
#[cfg(feature = "repository")]
pub(super) fn untagged(name: &str) -> String {
    let own = match name.rsplit_once('-') {
        Some((own, tag)) if tag.len() == 12 && tag.chars().all(|c| c.is_ascii_hexdigit()) => own,
        _ => return name.to_string(),
    };
    match own.starts_with(|c: char| c.is_ascii_digit()) {
        true => format!("x{own}"),
        false => own.to_string(),
    }
}

/// The select `tree` of one fact of `_`, any entity, with a variable for it:
/// each answer is a fact, which shows the entity it is of.
pub(crate) fn of_any(tree: &Syntax) -> Option<Syntax> {
    let fact = match tree.operand()?.items.as_slice() {
        [fact] if tree.applies() == Some(ASK) && is_fact(fact) => fact,
        _ => return None,
    };
    let Syntax::Application(subject, operand) = fact else {
        return None;
    };
    // A count is of the entity it reads, which `_` is none of.
    let folds = |item: &Syntax| ["count", "distinct"].contains(&item.applies().unwrap_or(""));
    if operand.items.iter().any(folds) {
        return None;
    }
    let named = Syntax::Application(Box::new(made("of")), operand.clone());
    (**subject == Syntax::Blank).then(|| apply(ASK, vec![named]))
}

/// Whether `item` is a primitive resolver fact, `(_ claim-one {…})`.
fn resolves(item: &Syntax) -> bool {
    matches!(super::primitive::Fact::read(item), Ok(Some(_)))
}

/// The select over `premises` that shows what `fact`, one of them, binds.
pub(crate) fn said(fact: &Syntax, premises: &[Syntax]) -> String {
    let head = shown(fact, premises);
    let premises: Vec<String> = premises.iter().map(Syntax::to_string).collect();
    format!("(select {head} {})", premises.join(" "))
}

/// The head that shows what `first`, a fact, binds: a record with a member a
/// variable. Where it binds none, what the premises after it do.
fn shown(first: &Syntax, rest: &[Syntax]) -> Syntax {
    let mut names = named(first);
    if names.is_empty() {
        let bound = rest.iter().filter(|it| it.applies() != Some("unless"));
        names = bound.flat_map(named).collect();
        let mut seen = BTreeSet::new();
        names.retain(|name| seen.insert(name.clone()));
    }
    if names.is_empty() {
        return Syntax::Map(vec![(
            keyword("found"),
            Syntax::Constant(Value::Boolean(true)),
        )]);
    }
    let premises: Vec<&Syntax> = std::iter::once(first).chain(rest).collect();
    let missing = super::optional::missing(&premises);
    let said = |name: String| match missing.contains(&name) {
        true => apply("option", vec![Syntax::Variable(name)]),
        false => Syntax::Variable(name),
    };
    let values: Vec<Syntax> = names.into_iter().map(said).collect();
    let entries: Option<Vec<_>> = values.iter().cloned().map(member).collect();
    entries.map_or(Syntax::Tuple(values), Syntax::Map)
}

/// The member of a record that shows `value`, a variable or `(option ?x)`,
/// under its name, where the name is one a member may have.
fn member(value: Syntax) -> Option<(Syntax, Syntax)> {
    let Syntax::Variable(name) = option(&value).unwrap_or(&value) else {
        return None;
    };
    let plain = name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    plain.then(|| (keyword(name), value.clone()))
}

/// The variables `tree` names, each once, in the order written.
fn named(tree: &Syntax) -> Vec<String> {
    let mut names = Vec::new();
    tree.variables(&mut names);
    let mut seen = BTreeSet::new();
    names.retain(|name| seen.insert(name.clone()));
    names
}

/// Whether `premise` names `name` where it must hold.
fn binds(premise: &Syntax, name: &str) -> bool {
    premise.applies() != Some("unless") && named(premise).iter().any(|held| held == name)
}

/// The parts of `tree`, what is quoted left whole.
fn parts(tree: &Syntax) -> Vec<&Syntax> {
    match tree {
        _ if quotes(tree) => Vec::new(),
        Syntax::Application(operator, operand) => std::iter::once(&**operator)
            .chain(&operand.items)
            .chain(operand.terms.values())
            .collect(),
        Syntax::Map(entries) => entries
            .iter()
            .flat_map(|(key, value)| [key, value])
            .collect(),
        Syntax::Tuple(items) => items.iter().collect(),
        _ => Vec::new(),
    }
}

fn quotes(tree: &Syntax) -> bool {
    use crate::primitive::{QUASIQUOTE, QUOTE};
    matches!(tree.applies(), Some(QUOTE | QUASIQUOTE))
}

/// `tree` with what `change` gives in place of each part it answers for, the
/// outermost first, and what is quoted left as it is.
pub(crate) fn changed(tree: &Syntax, change: &mut dyn FnMut(&Syntax) -> Option<Syntax>) -> Syntax {
    if let Some(made) = change(tree) {
        return made;
    }
    match tree {
        _ if quotes(tree) => tree.clone(),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(changed(operator, change)),
            Parameters {
                items: (operand.items.iter())
                    .map(|item| changed(item, change))
                    .collect(),
                terms: (operand.terms.iter())
                    .map(|(name, term)| (name.clone(), changed(term, change)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (changed(key, change), changed(value, change)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| changed(item, change)).collect())
        }
        other => other.clone(),
    }
}

/// The variable that holds what the gather `at` of a head comes to.
fn holds(at: usize) -> Syntax {
    made(&format!("gathered-{at}"))
}

/// The word `part` gathers by, where it does: `count` of `(count ?t)`, and
/// `spread` of a spread of rows, `... (list ROW :by ?at)`.
fn gathers_by(part: &Syntax) -> Option<&'static str> {
    if crate::pattern::rest_of(part).is_some() {
        return Some(SPREAD);
    }
    let word = part.applies()?;
    let held = part
        .operand()
        .is_some_and(|operand| !operand.items.is_empty());
    GATHERS.into_iter().find(|known| held && *known == word)
}

/// The word a spread of rows is gathered under.
const SPREAD: &str = "spread";

/// The word of what a list is of, where that is a combination of values.
const GROUP: &str = "group";

/// `head` with the variable each gather's value is held in in its place
/// ([`holds`]), and the gathers, each once.
fn gathered(head: &Syntax) -> (Syntax, Vec<(&'static str, Syntax)>) {
    let mut gathers: Vec<(&'static str, Syntax)> = Vec::new();
    let read = changed(head, &mut |part| {
        let word = gathers_by(part)?;
        let at = gathers.iter().position(|(_, held)| held == part);
        let at = at.unwrap_or_else(|| {
            gathers.push((word, part.clone()));
            gathers.len() - 1
        });
        Some(match word {
            SPREAD => crate::pattern::rest(holds(at)),
            _ => holds(at),
        })
    });
    (read, gathers)
}

/// `tree` with `?x` for each `(option ?x)` of `over`: the reads that hold it.
fn present(tree: &Syntax, over: &str) -> Syntax {
    changed(tree, &mut |part| match option(part) {
        Some(held @ Syntax::Variable(name)) if name == over => Some(held.clone()),
        _ => None,
    })
}

/// The fact that `relation` of `subject` is `value`.
fn apply_parts_of(subject: Syntax, relation: &Syntax, value: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(subject),
        Parameters {
            items: vec![relation.clone(), value],
            ..Parameters::default()
        },
    )
}

/// `(subject :relation value)`.
fn fact(subject: &Syntax, relation: &str, value: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(subject.clone()),
        Parameters {
            items: vec![keyword(relation), value],
            ..Parameters::default()
        },
    )
}

/// `(deduce {:when #{premise…} :assert #{fact}})`.
fn deduce(premises: Vec<Syntax>, fact: Syntax) -> Syntax {
    let sides = vec![
        (keyword("when"), set(premises)),
        (keyword("assert"), set(vec![fact])),
    ];
    apply("deduce", vec![Syntax::Map(sides)])
}

/// `({:value ?source :default fallback} coalesce into)`.
fn coalesced(source: Syntax, fallback: Syntax, into: Syntax) -> Syntax {
    let given = vec![(keyword("value"), source), (keyword("default"), fallback)];
    apply_parts(Syntax::Map(given), "coalesce", into)
}

/// An entity of a select's own: what its rows are of, or what stands for a
/// value that is not there.
fn own(name: &str) -> Syntax {
    let named = crate::syntax::entity(&format!("select:{name}"));
    named.map_or(Syntax::Blank, Syntax::Constant)
}

/// A select that gathers, read as one that reads what rules of its own
/// gathered.
#[derive(Debug)]
pub(crate) struct Lifted {
    /// The select, each gather of its head a variable a premise reads.
    pub tree: Syntax,
    /// A claim of each relation the rules conclude.
    pub claims: Vec<Syntax>,
    /// The rule each gather is worked out by.
    pub rules: Vec<Syntax>,
}

impl Lifted {
    /// The short name of a relation of the select's own, claimed: what the
    /// gather `at` of the head is worked out in.
    /// What a combination is says one thing of it, and any other relation is of
    /// each value it has.
    fn claimed(&mut self, word: &str, at: usize, domain: &str, short: &str) -> String {
        let star = if word == GROUP { "" } else { "*" };
        let relation = format!("{short}/{word}-{at}{star}");
        self.claims.push(apply(
            "concept",
            vec![
                keyword(&relation),
                keyword("the"),
                keyword(&format!("{domain}/{word}-{at}")),
                keyword("as"),
                Syntax::Reference("any".into()),
            ],
        ));
        relation
    }
}

/// A variable of a select's own, which a refusal says as `_`.
fn made(tag: &str) -> Syntax {
    Syntax::Variable(crate::syntax::tagged("", tag))
}

/// The variable of the entity that stands for one combination of the values of
/// `names`, what it is made of, and the premises that say so, the last that it
/// is made of those. A value that may be missing is told apart by one that
/// stands for it.
fn stands_for(names: &[String], missing: &BTreeSet<String>) -> (Syntax, Vec<Syntax>, Vec<Syntax>) {
    let (mut parts, mut stands) = (Vec::new(), Vec::new());
    for (at, name) in names.iter().enumerate() {
        let mut part = Syntax::Variable(name.clone());
        if missing.contains(name) {
            let known = made(&format!("gathered-known-{at}"));
            stands.push(coalesced(part, own("none"), known.clone()));
            part = known;
        }
        parts.push(part);
    }
    let of = made("gathered");
    let made_of = parts.iter().enumerate();
    let made_of = made_of.map(|(at, part)| (keyword(&at.to_string()), part.clone()));
    let made_of = Syntax::Map(made_of.collect());
    stands.push(apply_parts(made_of, "entity-from", of.clone()));
    (of, parts, stands)
}

/// A premise that always holds, and reads nothing.
pub(super) fn holding() -> Result<Syntax, Refusal> {
    let none = crate::syntax::number("0").map_err(|error| (Vec::new(), error))?;
    Ok(apply_parts(made("holding"), "=", Syntax::Constant(none)))
}

/// The value of `name` as a row holds it, marked where it may be missing.
fn marked(name: &str, missing: &BTreeSet<String>) -> Syntax {
    let variable = Syntax::Variable(name.into());
    match missing.contains(name) {
        true => apply("option", vec![variable]),
        false => variable,
    }
}

/// The select `tree` with each gather a premise names and no other one reads,
/// `(?n = (count ?tag))`, said in the head in the place of its name; `None`
/// where there is none. The two spellings are one select, as they are one rule.
pub(crate) fn saying(tree: &Syntax) -> Option<Syntax> {
    let (head, premises) = head(tree)?;
    let found = premises.iter().enumerate();
    let found = found.filter_map(|(at, premise)| Some((at, names_a_gather(premise)?)));
    let found: Vec<(usize, Named)> = found.collect();
    let alone = |(at, one): &&(usize, Named)| {
        let mut others = premises.iter().enumerate().filter(|(other, _)| other != at);
        named(head).contains(&one.name)
            && shows_in(head, &one.name)
            && !others.any(|(_, premise)| names(premise).contains(&one.name))
    };
    let shown: Vec<&(usize, Named)> = found.iter().filter(alone).collect();
    if shown.is_empty() {
        return None;
    }
    let gathers = shown.iter().map(|(_, one)| {
        let gather = apply(one.word, vec![Syntax::Variable(one.of.clone())]);
        (one.name.clone(), gather)
    });
    let head = crate::pattern::replaced(head, &gathers.collect());
    let left = premises.iter().enumerate();
    let left = left.filter(|(at, _)| !shown.iter().any(|(other, _)| other == at));
    let left = left.map(|(_, premise)| premise.clone());
    Some(apply(ASK, std::iter::once(head).chain(left).collect()))
}

/// Of `premises`, those that have to hold for an answer of the values of
/// `groups` to be there, and those each of `gathers` is made of. Which are
/// which is a rule's to say ([`Branches`]), and as in a rule something that has
/// to hold says which values of `groups` there are.
fn parted(
    groups: &[String],
    gathers: &[(&'static str, Syntax)],
    premises: &[Syntax],
) -> Result<(Premises, Vec<Premises>), Error> {
    let read: Vec<Vec<String>> = premises.iter().map(names).collect();
    let binds: Vec<bool> = premises.iter().map(super::fold::binds).collect();
    let root: Names = groups.iter().cloned().collect();
    let shows = |(_, part): &(&'static str, Syntax)| -> Names {
        let held = names(part).into_iter();
        held.filter(|name| !root.contains(name)).collect()
    };
    let shows: Vec<Names> = gathers.iter().map(shows).collect();
    let all: Premises = (0..premises.len()).collect();
    let branches = Branches {
        read: &read,
        binds: &binds,
    };
    let (moved, mut led) = branches.apart(&all, &all, &Premises::new(), &root, &shows, &shows);
    let mut there: Premises = all.difference(&moved).copied().collect();
    let finds = |there: &Premises, name: &String| {
        there
            .iter()
            .any(|at| binds[*at] && read[*at].contains(name))
    };
    // What has a greatest is there.
    if !groups.iter().all(|name| finds(&there, name)) {
        for ((word, _), led) in gathers.iter().zip(&led) {
            if matches!(*word, "max" | "min") {
                there.extend(led);
            }
        }
    }
    if let Some(free) = groups.iter().find(|name| !finds(&there, name))
        && let Some(reads) = all
            .iter()
            .find(|at| binds[**at] && read[**at].contains(free))
    {
        return Err(ShapeError::Unrooted {
            free: free.clone(),
            line: rooting(&premises[*reads], free).to_string(),
        }
        .into());
    }
    // What the head says beside its gather too is there, and is its own.
    for (shows, led) in shows.iter().zip(&mut led) {
        if shows.is_empty() {
            led.extend(&there);
        }
    }
    Ok((there, led))
}

/// The select `tree` with each gather of its head worked out by a rule of its
/// own, in a relation of the domain `domain`, short name `short`; `None` where
/// its head gathers nothing.
///
/// The rule is over the select's premises. Its subject stands for the values
/// of the variables the head holds outside a gather, so it gathers for each
/// of their combinations:
///
/// ```clj
/// (deduce {:when #{premise… ({:0 ?item} entity-from ?of)}
///          :assert #{(?of :count-0* (count ?tag))}})
/// (select {:item ?item :tags ?gathered}
///   premise… ({:0 ?item} entity-from ?of) (?of :count-0* ?gathered))
/// ```
///
/// What leads only to the thing gathered may find nothing, as in a rule
/// ([`Branches`]), and the gather is `0`, `#{}` or `[]` there. There is no
/// greatest of nothing, and no answer there.
pub(crate) fn lift(tree: &Syntax, domain: &str, short: &str) -> Result<Option<Lifted>, Refusal> {
    let Some((head, premises)) = head(tree) else {
        return Ok(None);
    };
    let (read, gathers) = gathered(head);
    if gathers.is_empty() {
        return Ok(None);
    }
    let refuse = |error: String| -> Refusal { (vec![Segment::Item(0)], Error::Refused(error)) };
    let missing = super::optional::missing(&premises.iter().collect::<Vec<_>>());
    let mut groups = named(&read);
    groups.retain(|name| !crate::syntax::unwritten(name));
    // The entity that stands for one combination, and the premises that say
    // it. A value that may be missing is told apart by one that stands for it.
    let (subject, parts, stands) = match groups.is_empty() {
        true => (own("answer"), Vec::new(), Vec::new()),
        false => stands_for(&groups, &missing),
    };
    let mut lifted = Lifted {
        tree: Syntax::Blank,
        claims: Vec::new(),
        rules: Vec::new(),
    };
    let (there, led) = parted(&groups, &gathers, premises).map_err(|error| {
        let refusal: Refusal = (vec![Segment::Item(0)], error);
        refusal
    })?;
    let those =
        |held: &Premises| -> Vec<Syntax> { held.iter().map(|at| premises[*at].clone()).collect() };
    let mut known = those(&there);
    known.extend(stands.iter().cloned());
    let mut reads = known.clone();
    for (at, (word, part)) in gathers.iter().enumerate() {
        let over = part.operand().and_then(|operand| operand.items.first());
        let over = match over {
            Some(Syntax::Variable(over)) => Some(over.as_str()),
            _ => None,
        };
        let optional = over.filter(|over| missing.contains(*over));
        let relation = lifted.claimed(word, at, domain, short);
        // The greatest and the least are elected where they are read, among
        // the values, each a fact.
        let elects =
            matches!(*word, "max" | "min") && over.is_some() && wrapped(part, word).is_some();
        let value = match (elects, over) {
            (true, Some(over)) => Syntax::Variable(over.into()),
            _ if *word == SPREAD => Syntax::Tuple(vec![part.clone()]),
            _ => part.clone(),
        };
        let mut body = those(&there.union(&led[at]).copied().collect());
        if let Some(over) = optional {
            body = body.iter().map(|premise| present(premise, over)).collect();
        }
        body.extend(stands.iter().cloned());
        if *word == SPREAD && !groups.is_empty() {
            // A list is of something its rule reads, so what stands for the
            // combination is a thing that says which one it is.
            let group = lifted.claimed(GROUP, at, domain, short);
            let members = parts.iter().enumerate();
            let members =
                members.map(|(at, part)| (keyword(&super::ask::row_field(at)), part.clone()));
            let says = fact(&subject, &group, Syntax::Map(members.collect()));
            lifted.rules.push(deduce(known.clone(), says.clone()));
            // It is found by what it says from here on, and is there whether or
            // not the list has anything in it.
            body.pop();
            body.extend([fact(&subject, &group, Syntax::Blank), says]);
        }
        lifted
            .rules
            .push(deduce(body, fact(&subject, &relation, value)));
        let held = holds(at);
        let read = |value| fact(&subject, &relation, value);
        if matches!(*word, "max" | "min") && optional.is_none() {
            reads.push(read(match elects {
                true => apply(word, vec![held]),
                false => held,
            }));
            continue;
        }
        let none = match *word {
            "count" => Syntax::Constant(
                crate::syntax::number("0").map_err(|error| (vec![Segment::Item(0)], error))?,
            ),
            "distinct" | SPREAD => {
                // The empty set is built by an equality, as the list is.
                let none = made(&format!("none-{at}"));
                let empty = match *word {
                    SPREAD => Syntax::Tuple(Vec::new()),
                    _ => crate::select::empty_set(),
                };
                reads.push(apply_parts(none.clone(), "=", empty));
                none
            }
            _ => {
                let over = over.unwrap_or_default();
                return Err(refuse(format!(
                    "{part} is of ?{over}, which may have no value, and nothing is the {word} of \
                     none: read ?{over} without `(option …)`"
                )));
            }
        };
        let found = made(&format!("found-{at}"));
        reads.push(read(apply("option", vec![found.clone()])));
        reads.push(coalesced(found, none, held));
    }
    lifted.tree = apply(ASK, [vec![read], reads].concat());
    Ok(Some(lifted))
}

/// The refusal of the select `tree` for what is wrong with its head by
/// itself, or beside its premises, which do not name what it says.
pub(crate) fn check(tree: &Syntax, relations: &Relations) -> Option<Refusal> {
    let (head, premises) = head(tree)?;
    let refuse = |error: Error| Some((vec![Segment::Item(0)], error));
    let refused = |error: String| refuse(Error::Refused(error));
    if premises.is_empty() {
        return refuse(asks_nothing(head));
    }
    if blank(head) {
        return refused(format!(
            "{head} says what an answer is, and `_` is no value: write a variable a condition \
             binds, or leave it out"
        ));
    }
    if let Some((record, key)) = said_twice(head) {
        return refused(format!("{record} says the key {} twice", key.spelled(true)));
    }
    let (read, gathers) = gathered(head);
    // A head's constant is filled in as written and goes through no concept,
    // so a name with no quote is refused here.
    let rows = gathers
        .iter()
        .filter_map(|(_, part)| crate::pattern::rest_of(part));
    let mut held = std::iter::once(&read).chain(rows);
    if let Some(error) = held.find_map(|part| super::claim::unquoted(None, part)) {
        return refuse(error);
    }
    if let Some(part) = computed(&read) {
        return refused(format!(
            "{head} holds {part}, which is no value: a head gathers by `count`, `distinct`, \
             `max`, `min` and `(list ?x :by ?at)`, and what a formula gives is bound to a \
             variable in a condition, which the head then says"
        ));
    }
    let mut each = named(head).into_iter();
    if let Some(name) = each.find(|name| !premises.iter().any(|premise| binds(premise, name))) {
        return refused(format!(
            "{head} says ?{name}, which no condition of the select binds"
        ));
    }
    // What a condition names of all that others find is one value already.
    let found = premises.iter().enumerate();
    let found = found.filter_map(|(at, premise)| Some((at, names_a_gather(premise)?)));
    let found: Vec<(usize, Named)> = found.collect();
    let beside = named(&read);
    if let Some((at, one)) = found.iter().find(|(_, one)| beside.contains(&one.of)) {
        let why = ShapeError::Beside(premises[*at].to_string(), one.of.clone());
        return Some((vec![Segment::Item(at + 1)], why.into()));
    }
    for (word, part) in &gathers {
        let Some(Syntax::Variable(of)) = wrapped(part, word) else {
            continue;
        };
        if found.iter().any(|(_, one)| one.name == *of) {
            return refuse(super::fold::one_of_all(part, of));
        }
        if beside.contains(of) {
            return refuse(ShapeError::Beside(part.to_string(), of.clone()).into());
        }
    }
    let held: Vec<&Syntax> = premises.iter().collect();
    let mut unmarked = super::optional::unmarked_head(head, &held, relations).into_iter();
    unmarked.next().and_then(refuse)
}

/// The refusal of a select of `head` and no premise.
fn asks_nothing(head: &Syntax) -> Error {
    Error::Refused(format!(
        "`(select {head})` says what an answer is and no condition: write the conditions after \
         it, as in `(select {{:name ?name}} (?item :grocery/name ?name))`"
    ))
}

/// Whether `tree`, a head, holds a `_` where a value stands.
fn blank(tree: &Syntax) -> bool {
    *tree == Syntax::Blank
        || !crate::select::is_empty_set(tree) && parts(tree).into_iter().any(blank)
}

/// The first record in `tree`, a head, that says one key twice, and the key.
fn said_twice(tree: &Syntax) -> Option<(&Syntax, &Syntax)> {
    if let Syntax::Map(entries) = tree
        && !crate::select::is_set(tree)
    {
        let mut told = Vec::with_capacity(entries.len());
        for (written, _) in entries {
            let Ok(key) = crate::syntax::key(written) else {
                continue;
            };
            if told.contains(&key) {
                return Some((tree, written));
            }
            told.push(key);
        }
    }
    parts(tree).into_iter().find_map(said_twice)
}

/// The first part of `read`, a head with its gathers taken out, that is
/// neither a value nor a variable.
fn computed(read: &Syntax) -> Option<&Syntax> {
    let held = crate::pattern::rest_of(read).or(option(read));
    match held {
        Some(Syntax::Variable(_)) => None,
        Some(_) => Some(read),
        None if matches!(read, Syntax::Application(..))
            && read.applies() != Some(crate::primitive::QUOTE) =>
        {
            Some(read)
        }
        None => parts(read).into_iter().find_map(computed),
    }
}

/// The variables the head of the select `tree`, one that gathers nothing,
/// holds, in the order its row holds them.
fn columns(head: &Syntax) -> Vec<String> {
    named(head)
}

/// What the rows of the select `tree` are read as: a relation of the
/// notation's own, of one record with a member for each variable of its head,
/// `{:r0 ?item :r1 (option ?note)}`. Each is one value, so no two rows are
/// read back crossed, and equal rows are one. Where `apart`, as a query
/// asked with no rule takes them, each variable is a field instead.
///
/// A row is of a thing it shows, where a premise reads one ([`shows`]). A
/// change of one thing then moves the rows of that thing alone, and a select
/// kept live does not read the others again.
///
/// `None` where `tree` has no head.
pub(crate) fn row(tree: &Syntax, apart: bool) -> Option<Syntax> {
    let (head, premises) = head(tree)?;
    let missing = super::optional::missing(&premises.iter().collect::<Vec<_>>());
    let fields = columns(head)
        .into_iter()
        .enumerate()
        .map(|(at, name)| (super::ask::row_field(at), marked(&name, &missing)));
    // A row holds one value that is always there.
    let there = || (HOLDS.to_string(), Syntax::Constant(Value::Boolean(true)));
    let fields: Vec<(String, Syntax)> = fields.chain(std::iter::once(there())).collect();
    let terms = match apart {
        true => fields.into_iter().collect(),
        false => {
            let members = fields
                .into_iter()
                .map(|(name, held)| (keyword(&name), held));
            [(ROW_FIELD.to_string(), Syntax::Map(members.collect()))].into()
        }
    };
    let subject = shows(head, premises, &missing).filter(|_| !apart);
    Some(Syntax::Application(
        Box::new(Syntax::Reference(crate::select::ROW.into())),
        Parameters {
            items: vec![subject.unwrap_or_else(|| own("answer"))],
            terms,
        },
    ))
}

/// The first variable of `head` that a fact of `premises` reads as its subject,
/// and so is an entity wherever they hold.
fn shows(head: &Syntax, premises: &[Syntax], missing: &BTreeSet<String>) -> Option<Syntax> {
    // `(?a = ?b)` has the shape of a fact, and says nothing of an entity.
    let subject = |premise: &Syntax| match premise {
        Syntax::Application(subject, _) => match &**subject {
            Syntax::Variable(name) => Some(name.clone()),
            _ => None,
        },
        _ => None,
    };
    let held = premises.iter().filter(|premise| is_fact(premise));
    let subjects: Vec<String> = held.filter_map(subject).collect();
    let mut names = named(head).into_iter();
    names
        .find(|name| subjects.contains(name) && !missing.contains(name))
        .map(Syntax::Variable)
}

/// The member of a row that says it holds, whatever else may be missing.
const HOLDS: &str = "holds";

/// The head of the select `tree`, as its author wrote it, each gather the variable its value is held
/// in, to be filled from a row of it ([`filled`]).
pub(crate) fn template(tree: &Syntax) -> Option<Syntax> {
    let read = crate::view::shape::spread::written(tree).ok().flatten();
    head(read.as_ref().unwrap_or(tree)).map(|(head, _)| gathered(head).0)
}

/// `head`, a [`template`], filled from a row of its select, `value` giving
/// what the row says under a label.
pub(crate) fn filled(
    head: &Syntax,
    value: &dyn Fn(&str) -> Result<Option<Syntax>, Error>,
) -> Result<Syntax, Error> {
    let record = value(ROW_FIELD)?;
    let mut held = std::collections::BTreeMap::new();
    for (at, name) in columns(head).into_iter().enumerate() {
        let label = super::ask::row_field(at);
        let found = match &record {
            Some(Syntax::Map(members)) => {
                let mut members = members.iter();
                let member = members.find(|(key, _)| super::member(key) == Some(&label));
                member.map(|(_, value)| value.clone())
            }
            _ => value(&label)?,
        };
        held.extend(found.map(|found| (name, found)));
    }
    let nothing = || Error::Refused(format!("a match fills nothing of {head}"));
    // What a query shows is a fact, of its subject and its value.
    if let Some((Some(subject), relation, is)) = fact_parts(head) {
        let of = fill(subject, &held).ok_or_else(nothing)?;
        let is = fill(&is, &held).ok_or_else(nothing)?;
        return Ok(apply_parts_of(of, relation, is));
    }
    fill(head, &held).ok_or_else(nothing)
}

/// The key `written` in a head, filled. A text or a type word that names a
/// member is its keyword, as in a record that is stored and read back.
fn fill_key(written: &Syntax, held: &std::collections::BTreeMap<String, Syntax>) -> Option<Syntax> {
    let name = match written {
        Syntax::Constant(Value::String(name)) if crate::compile::label(name) => Some(name),
        Syntax::Reference(name) if super::is_type_word(name) => Some(name),
        _ => None,
    };
    match name {
        Some(name) => Some(keyword(name)),
        None => fill(written, held),
    }
}

/// `head` with the value of each variable `held` has in its place, and each
/// member or item whose variable it has none for left out.
fn fill(head: &Syntax, held: &std::collections::BTreeMap<String, Syntax>) -> Option<Syntax> {
    match option(head).unwrap_or(head) {
        Syntax::Variable(name) => held.get(name).cloned(),
        empty if crate::select::is_empty_set(empty) => Some(empty.clone()),
        Syntax::Map(entries) => {
            let mut filled: Vec<(Syntax, Syntax)> = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                // What a set takes after `...`, each member once.
                if let Some(run) = crate::pattern::rest_of(value) {
                    for member in run_of(run, held) {
                        let entry = (key.clone(), member);
                        if !filled.contains(&entry) {
                            filled.push(entry);
                        }
                    }
                    continue;
                }
                let Some(entry) = fill_key(key, held).zip(fill(value, held)) else {
                    continue;
                };
                // A set holds a member once.
                if !filled.contains(&entry) {
                    filled.push(entry);
                }
            }
            if !crate::select::is_set(head) {
                return Some(Syntax::Map(filled));
            }
            // A set says its members in the order it keeps them.
            let set = match filled.is_empty() {
                true => crate::select::empty_set(),
                false => Syntax::Map(filled),
            };
            Some(match set.value() {
                Ok(value) => crate::compile::written(&value),
                Err(_) => set,
            })
        }
        Syntax::Tuple(items) => {
            let mut filled = Vec::with_capacity(items.len());
            for item in items {
                match crate::pattern::rest_of(item) {
                    Some(run) => filled.extend(run_of(run, held)),
                    None => filled.extend(fill(item, held)),
                }
            }
            Some(Syntax::Tuple(filled))
        }
        other => Some(other.clone()),
    }
}

/// What stands in place of `... run` in a head: the items of the tuple, or the
/// members of the set, that `run` is.
fn run_of(run: &Syntax, held: &std::collections::BTreeMap<String, Syntax>) -> Vec<Syntax> {
    match fill(run, held) {
        Some(Syntax::Tuple(items)) => items,
        Some(set) => {
            let members = super::members(&set).unwrap_or_default();
            members.into_iter().cloned().collect()
        }
        None => Vec::new(),
    }
}

/// The refusal of the select `tree` whose head gathers over what a formula of
/// the notation's own gives, whose code no rule may hold.
pub(crate) fn unruled(tree: &Syntax) -> Option<Refusal> {
    let (head, premises) = head(tree)?;
    let (_, gathers) = gathered(head);
    let (_, part) = gathers
        .first()
        .filter(|_| super::ask::asks_supplied(premises))?;
    let error = Error::Unsupported(format!(
        "{part} gathers what a formula of the notation's own gives, which no rule holds: select \
         the rows, and gather them where they are read"
    ));
    Some((vec![Segment::Item(0)], error))
}
