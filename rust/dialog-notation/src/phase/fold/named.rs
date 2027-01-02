//! What a premise names of all that others find: `(?n = (count ?t))` binds
//! `?n` to how many `?t` they find, `(?s = (distinct ?t))` binds `?s` to the
//! set of them, and `(?m = (max ?t))` and `(?m = (min ?t))` bind `?m` to the
//! greatest and the least, for each value of what the head names beside it.
//!
//! What leads only to `?t` may find nothing, and then `?n` is `0` and `?s`
//! `#{}` ([`crate::view::shape::branches`]). There is no greatest of nothing,
//! and the rule finds nothing there.
//!
//! Where no other premise reads `?n`, the rule is the one that says `(count
//! ?t)` in its head. Where one does, `(?n > 3)`, the count is a fold of its
//! own, as a read's is ([`super::folding`]).

use std::collections::BTreeSet;

use super::{Folding, HEAD_FOLDS, Lifted, no_number, placed, renamed, told_as};
use crate::Error;
use crate::phase::claim::Relations;
use crate::phase::{applied_layer, fact_parts, formula_parts, keyword, wrapped};
use crate::primitive::listed;
use crate::syntax::{Parameters, Syntax};
use crate::view::shape::ShapeError;
use crate::view::shape::branches::{Branches, Names, Premises, rooting};
use crate::view::shape::spread::Gather;

/// A premise that names what is gathered.
pub(crate) struct Named {
    /// The variable it names it by.
    pub name: String,
    /// `count`, `distinct`, `max` or `min`.
    pub word: &'static str,
    /// What is gathered.
    pub of: String,
    /// What one is taken by, `?n` of `(?m = (max ?t :by ?n))`, where that is
    /// not what is gathered.
    pub by: Option<String>,
}

impl Named {
    /// Whether it is one of what is gathered, and none of nothing.
    fn elects(&self) -> bool {
        HEAD_FOLDS.contains(&self.word)
    }

    /// The gather it names.
    pub(crate) fn gather(&self) -> Syntax {
        self.taking(Syntax::Variable(self.of.clone()))
    }

    /// `of` gathered as it gathers.
    fn taking(&self, of: Syntax) -> Syntax {
        match &self.by {
            Some(by) => crate::phase::apply(
                self.word,
                vec![
                    of,
                    crate::phase::keyword("by"),
                    Syntax::Variable(by.clone()),
                ],
            ),
            None => applied(self.word, of),
        }
    }

    /// What it goes over: what is gathered and what one is taken by.
    fn goes_over(&self) -> Names {
        std::iter::once(&self.of).chain(&self.by).cloned().collect()
    }
}

/// What `premise` names, `(?n = (count ?t))`, either way round.
pub(crate) fn names_a_gather(premise: &Syntax) -> Option<Named> {
    let (left, "=", right) = formula_parts(premise).or_else(|| turned(premise))? else {
        return None;
    };
    let (Syntax::Variable(name), gather) = (match left {
        Syntax::Variable(_) => (left, right),
        _ => (right, left),
    }) else {
        return None;
    };
    if let Some((Syntax::Variable(of), Syntax::Variable(by))) = listed(gather) {
        return Some(Named {
            name: name.clone(),
            word: HEAD_FOLDS
                .into_iter()
                .find(|word| gather.applies() == Some(*word))?,
            of: of.clone(),
            by: (by != of).then(|| by.clone()),
        });
    }
    let word = match Gather::written(gather) {
        Some(node) => Gather::of(&node)?.word(),
        None => HEAD_FOLDS
            .into_iter()
            .find(|word| wrapped(gather, word).is_some())?,
    };
    let Some(Syntax::Variable(of)) = wrapped(gather, word) else {
        return None;
    };
    Some(Named {
        name: name.clone(),
        word,
        of: of.clone(),
        by: None,
    })
}

/// `((count ?t) = ?n)`: an equality whose first side is applied.
fn turned(premise: &Syntax) -> Option<(&Syntax, &str, &Syntax)> {
    let Syntax::Application(left, operand) = premise else {
        return None;
    };
    match (operand.items.as_slice(), operand.terms.is_empty()) {
        ([Syntax::Reference(name), right], true) if name == "=" => Some((left, "=", right)),
        _ => None,
    }
}

/// What of a head a `max` or a `min` may stand for.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Takes {
    /// Its whole value alone, `(max {:n ?t} :by ?t)`, and no field of it.
    Whole,
    /// Its value, which is markup: that shows values, and gathers none by
    /// itself.
    Markup,
    /// A part of its value too.
    Parts,
}

/// The premises of a form once what they name is lifted.
pub(super) struct Told {
    /// The heads, each with a count in the place of the name of one that no
    /// premise reads.
    pub heads: Vec<Syntax>,
    /// The premises, each with the place of the one it was written as.
    pub premises: Vec<(usize, Syntax)>,
}

/// `premises`, of a form that concludes `heads`, without those that name what
/// they gather. `writes` says that the form is no deduction, so its heads
/// gather nothing, and `takes` what a head elects by.
pub(super) fn told(
    heads: &[Syntax],
    written: &[&Syntax],
    writes: bool,
    takes: Takes,
    relations: &Relations,
    lifted: &mut Lifted,
) -> Result<Option<Told>, (usize, Error)> {
    let all: Vec<(usize, Named)> = (written.iter().enumerate())
        .filter_map(|(at, premise)| Some((at, names_a_gather(premise)?)))
        .collect();
    if all.is_empty() {
        return Ok(None);
    }
    for (index, (at, one)) in all.iter().enumerate() {
        if let Some((first, _)) = all[..index]
            .iter()
            .find(|(_, other)| other.name == one.name)
        {
            let (first, again) = (written[*first].to_string(), written[*at].to_string());
            // Which is written first says nothing.
            let (one, other) = match first <= again {
                true => (first, again),
                false => (again, first),
            };
            return Err((*at, Error::Twofold(one, other)));
        }
    }
    // What the head's names have one value of is no more to choose from.
    let one_already = |of: &str| all.iter().find(|(_, one)| one.name == of);
    for (at, one) in &all {
        if one_already(&one.of).is_some() {
            return Err((*at, one_of_all(written[*at], &one.of)));
        }
    }
    for head in heads {
        let value = fact_parts(head).map(|(_, _, value)| value);
        let word = value.as_ref().and_then(Syntax::applies);
        let of = value.as_ref().zip(word);
        if let Some(Syntax::Variable(of)) = of.and_then(|(value, word)| wrapped(value, word))
            && let Some((at, _)) = one_already(of)
        {
            return Err((*at, one_of_all(head, of)));
        }
    }
    let read = |name: &str| {
        let mut others = written
            .iter()
            .filter(|premise| names_a_gather(premise).is_none());
        others.any(|premise| super::names(premise).iter().any(|held| held == name))
    };
    let (shown, asked): (Vec<_>, Vec<_>) = all.iter().partition(|(_, one)| {
        let shown = |head| shows(head, &one.name);
        // A part of a value gathers for itself, and is read beside the rest.
        let part = || takes == Takes::Parts && one.by.is_none() && is_part(heads, &one.name);
        let alone = || !one.elects() || part() || elects_alone(heads, &one.name, written);
        !writes && !read(&one.name) && heads.iter().all(shown) && alone()
    });
    let over = hanging(heads, written, &all, &asked);
    if !over.is_empty() {
        return after(
            heads, written, &over, &all, takes, writes, relations, lifted,
        );
    }
    let mut heads = heads.to_vec();
    for (_, one) in &shown {
        let gather = one.gather();
        for head in &mut heads {
            *head = match one.elects() {
                true => elected_in(head, one, takes == Takes::Whole),
                false => placed_in(head, &one.name, &gather),
            };
        }
    }
    let gathers: BTreeSet<&String> = all.iter().map(|(_, one)| &one.name).collect();
    // What says something of a count is none of what is counted.
    let names: Vec<Vec<String>> = written
        .iter()
        .map(|premise| super::names(premise))
        .collect();
    let beside = |at: &usize| names[*at].iter().any(|name| gathers.contains(name));
    let of: Premises = (0..written.len()).filter(|at| !beside(at)).collect();
    let binds: Vec<bool> = written.iter().map(|premise| binds(premise)).collect();
    let mut root = Names::new();
    let mut gathered: Vec<Names> = Vec::new();
    for head in &heads {
        plain(head, false, written, &mut root, &mut gathered);
    }
    let bound: Names = of.iter().flat_map(|at| names[*at].clone()).collect();
    root.retain(|name| bound.contains(name));
    let mut shows: Vec<Names> = Vec::new();
    for (at, one) in &asked {
        if root.contains(&one.of) {
            return Err((
                *at,
                ShapeError::Beside(written[*at].to_string(), one.of.clone()).into(),
            ));
        }
        shows.push(one.goes_over());
    }
    shows.append(&mut gathered);
    let branches = Branches {
        read: &names,
        binds: &binds,
    };
    let (moved, reads) = branches.apart(&of, &of, &Premises::new(), &root, &shows, &shows);
    let holds: Premises = of.difference(&moved).copied().collect();
    let kept: Premises = reads[asked.len()..].iter().flatten().copied().collect();
    let mut premises: Vec<(usize, Syntax)> = Vec::new();
    for (at, premise) in written.iter().enumerate() {
        let gone = moved.contains(&at) && !kept.contains(&at);
        if !gone && names_a_gather(premise).is_none() {
            premises.push((at, (*premise).clone()));
        }
    }
    for ((at, one), read) in asked.iter().zip(&reads) {
        let made = Asked {
            one,
            written,
            names: &names,
            binds: &binds,
            root: &root,
            holds: &holds,
        }
        .fold(&branches, read, relations, lifted)
        .map_err(|error| (*at, error))?;
        premises.extend(made.into_iter().map(|premise| (*at, premise)));
    }
    premises.sort_by_key(|(at, _)| *at);
    Ok(Some(Told { heads, premises }))
}

/// The places of those of `asked` that gather only what goes with what another
/// of `all` gives: the names of who is as old as `?top`, `(?who :person/age
/// ?top) (?who :person/name ?n)`, where `?top` is the greatest age.
fn hanging(
    heads: &[Syntax],
    written: &[&Syntax],
    all: &[(usize, Named)],
    asked: &[&(usize, Named)],
) -> Premises {
    let mut root = Names::new();
    for head in heads {
        plain(head, false, written, &mut root, &mut Vec::new());
    }
    let given = |name: &String| all.iter().any(|(_, one)| one.name == *name);
    let premises: Vec<Vec<String>> = (written.iter())
        .filter(|premise| names_a_gather(premise).is_none())
        .map(|premise| super::names(premise))
        .collect();
    let hangs = |one: &Named| {
        let mut reached = one.goes_over();
        loop {
            let before = reached.len();
            for names in &premises {
                let led = |name: &String| reached.contains(name) && !root.contains(name);
                if names.iter().any(|name| led(name) && !given(name)) {
                    reached.extend(names.iter().cloned());
                }
            }
            if reached.len() == before {
                return reached.iter().any(|name| *name != one.name && given(name));
            }
        }
    };
    let over = asked.iter().filter(|(_, one)| hangs(one));
    over.map(|(at, _)| *at).collect()
}

/// [`told`] where those at `over` gather only what goes with what the others
/// of `all` give: the others are lifted first, and what they give is then read
/// as any value is, so it is part of what those gather.
#[allow(clippy::too_many_arguments)]
fn after(
    heads: &[Syntax],
    written: &[&Syntax],
    over: &Premises,
    all: &[(usize, Named)],
    takes: Takes,
    writes: bool,
    relations: &Relations,
    lifted: &mut Lifted,
) -> Result<Option<Told>, (usize, Error)> {
    let first: Vec<usize> = (0..written.len()).filter(|at| !over.contains(at)).collect();
    if let Some(at) = over.first()
        && all.iter().all(|(at, _)| over.contains(at))
    {
        return Err((
            *at,
            Error::Unsupported(format!(
                "{} gathers only what goes with what another gathers, and that only what goes with \
                 this: conclude one of them by a rule of its own, and read what that concludes",
                written[*at]
            )),
        ));
    }
    let premises: Vec<&Syntax> = first.iter().map(|at| written[*at]).collect();
    let Some(mut told) = self::told(heads, &premises, writes, takes, relations, lifted)
        .map_err(|(at, error)| (first[at], error))?
    else {
        return Ok(None);
    };
    for (at, _) in &mut told.premises {
        *at = first[*at];
    }
    let held = over.iter().map(|at| (*at, written[*at].clone()));
    told.premises.extend(held);
    told.premises.sort_by_key(|(at, _)| *at);
    let places: Vec<usize> = told.premises.iter().map(|(at, _)| *at).collect();
    let premises: Vec<&Syntax> = told.premises.iter().map(|(_, premise)| premise).collect();
    let mut rest = self::told(&told.heads, &premises, writes, takes, relations, lifted)
        .map_err(|(at, error)| (places[at], error))?;
    for (at, _) in rest.iter_mut().flat_map(|told| &mut told.premises) {
        *at = places[*at];
    }
    Ok(rest)
}

/// The refusal of `gather`, which gathers `of`, a name of all that others find.
pub(crate) fn one_of_all(gather: &Syntax, of: &str) -> Error {
    Error::Refused(format!(
        "{gather} gathers ?{of}, which is one value already, for each value of what the head \
         names: say ?{of} itself, or conclude ?{of} in a rule of its own, for each of what it is \
         to be gathered over, and gather what that concludes"
    ))
}

/// A count other premises read.
struct Asked<'a> {
    one: &'a Named,
    written: &'a [&'a Syntax],
    names: &'a [Vec<String>],
    binds: &'a [bool],
    root: &'a Names,
    /// The premises that have to hold.
    holds: &'a Premises,
}

impl Asked<'_> {
    /// The premises that read the count, which gathers what `read` finds.
    fn fold(
        &self,
        branches: &Branches<'_>,
        read: &Premises,
        relations: &Relations,
        lifted: &mut Lifted,
    ) -> Result<Vec<Syntax>, Error> {
        let Named { name, word, of, by } = self.one;
        // Those that hang on what is gathered. What names nothing but the
        // group says which groups there are, and that holds beside.
        let mut hung = Premises::new();
        let over = self.one.goes_over();
        let of_it = |at: &&usize| self.names[**at].iter().any(|name| over.contains(name));
        for at in read.iter().filter(of_it) {
            hung.extend(branches.piece(*at, read, self.root).0);
        }
        if !hung
            .iter()
            .any(|at| self.binds[*at] && self.names[*at].contains(of))
        {
            return Err(Error::Refused(format!(
                "({}) gathers ?{of}, and no other premise finds a ?{of}",
                shown(name, word, of)
            )));
        }
        let hidden: Names = (hung.iter().flat_map(|at| &self.names[*at]))
            .filter(|name| !self.root.contains(*name))
            .cloned()
            .collect();
        for (at, premise) in self.written.iter().enumerate() {
            let names_it = |held: &&String| hidden.contains(*held);
            if !self.names[at].contains(name) || names_a_gather(premise).is_some() {
                continue;
            }
            if let Some(held) = self.names[at].iter().find(names_it) {
                return Err(Error::Refused(format!(
                    "{premise} says ?{name}, which is of all ?{of} at once, beside ?{held}, which \
                     leads to one of them: say it of what is gathered in a rule of its own"
                )));
            }
        }
        let of_group = |held: &&String| self.root.contains(*held);
        let group: Names = (hung.iter().flat_map(|at| &self.names[*at]))
            .filter(of_group)
            .cloned()
            .collect();
        let all = group;
        let group = self.least(all.clone(), &hung);
        // What says the others is part of what is counted: it holds one value
        // of each for the one that is left.
        let mut dropped: Names = all.difference(&group).cloned().collect();
        for (at, gives) in self.determined(group.clone(), &hung).1.into_iter().rev() {
            if gives.is_disjoint(&dropped) {
                continue;
            }
            dropped.extend(self.names[at].iter().cloned());
            hung.insert(at);
        }
        // Of one thing written out there is no group to find: `(l:1 :list/item*
        // ?i)`.
        if group.is_empty()
            && let [only] = Vec::from_iter(&hung).as_slice()
            && let read = self.written[**only]
            && matches!(fact_parts(read), Some((Some(Syntax::Constant(_)), ..)))
            && let Some(read) = self.read(read, relations)
        {
            return Ok(vec![read]);
        }
        // The greatest of all there are is of no group either: it is said of one
        // entity the rule names itself.
        let of_all = (all.is_empty() && self.one.elects()).then(|| "all[gather]".to_string());
        let mut group = group.iter().chain(&of_all);
        let (Some(subject), None) = (group.next(), group.next()) else {
            return Err(Error::Unsupported(format!(
                "a premise reads ?{name}, which is one for each value of several variables, or \
                 for none: conclude it by a rule of its own, `(rule (deduce (?each :app/{word} \
                 ({word} ?{of}))) …)`, and read what that concludes"
            )));
        };
        let gives = |at: &&usize| self.binds[**at] && self.names[**at].contains(subject);
        // One that reads what is counted into the value it holds, `(?l
        // :list/limit ?n)`, has to hold too, but one that may hold none.
        let reads = |at: &usize| {
            let fact = super::super::fact_parts(self.written[*at]);
            self.names[*at].contains(name)
                && fact.is_some_and(|(.., value)| super::super::option(&value).is_none())
                && formula_parts(self.written[*at]).is_none()
        };
        let mut holds = self
            .holds
            .iter()
            .copied()
            .chain((0..self.written.len()).filter(reads));
        if !self.one.elects() && !holds.any(|at| gives(&&at)) {
            let first = hung.iter().find(gives).expect("the group is of these");
            return Err(ShapeError::Unrooted {
                free: subject.clone(),
                line: rooting(self.written[*first], subject).to_string(),
            }
            .into());
        }
        if let [only] = Vec::from_iter(&hung).as_slice()
            && let read = self.written[**only]
            && matches!(fact_parts(read), Some((Some(Syntax::Variable(held)), ..)) if held == subject)
            && let Some(read) = self.read(read, relations)
        {
            return Ok(vec![read]);
        }
        if *word == "count"
            && let Some((read, kind)) = no_number(name, &self.saying(), relations)
        {
            return Err(Error::Refused(format!(
                "?{name} is a count, a natural, and {read} gives it as {kind}: no count is of \
                 type {kind}"
            )));
        }
        // Dialog-DB finds the facts of an entity, and the count is one of those.
        if let Some((read, kind)) = self.no_entity(subject, relations) {
            return Err(Error::Unsupported(format!(
                "a premise reads ?{name}, which is one for each ?{subject}, a value of type \
                 {kind} by {read}: conclude it by a rule of its own, for each thing that has a \
                 ?{subject}, `(rule (deduce (?each :app/{word} ({word} ?{of}))) …)`, and read what \
                 that concludes"
            )));
        }
        // The rule names the two `?s` and `?v`, and what its author names so is
        // another thing.
        let taken: Names = (hung.iter().flat_map(|at| &self.names[*at]))
            .cloned()
            .collect();
        let apart = |name: &str| {
            let mut free = (2..).map(|count| format!("{name}{count}"));
            free.find(|name| !taken.contains(name))
                .expect("some name is free")
        };
        let mut moves = vec![
            (subject.as_str(), "s[gather]".to_string()),
            (of.as_str(), "v[gather]".to_string()),
            ("s", apart("s")),
            ("v", apart("v")),
            ("s[gather]", "s".to_string()),
            ("v[gather]", "v".to_string()),
        ];
        if let Some(by) = by {
            moves.push((by.as_str(), "r[gather]".to_string()));
            moves.push(("r", apart("r")));
            moves.push(("r[gather]", "r".to_string()));
        }
        let folded = |tree: &Syntax| {
            (moves.iter()).fold(tree.clone(), |tree, (from, to)| renamed(tree, from, to))
        };
        let mut when: Vec<Syntax> = hung.iter().map(|at| folded(self.written[*at])).collect();
        when.sort_by_cached_key(Syntax::to_string);
        when.dedup();
        let said = when
            .iter()
            .map(|premise| crate::data::text(premise.to_string()));
        let ranks = by.iter().map(|_| crate::data::text("by"));
        let framed = crate::data::tuple(
            [crate::data::text("gather"), crate::data::text(*word)]
                .into_iter()
                .chain(ranks)
                .chain(said),
        )?;
        let attribute = super::named_by(&framed, word);
        let short = super::short(&attribute);
        let kind = match *word {
            "count" => "natural".to_string(),
            _ if self.one.elects() => self.kind(&hung, relations),
            _ => "any".to_string(),
        };
        let claim = super::parsed(&format!("(concept :{short} :the {attribute} :as {kind})"))?;
        if !lifted.claims.contains(&claim) {
            let when = when
                .into_iter()
                .map(|premise| (Syntax::Reference(String::new()), premise));
            let ranks = by.as_ref().map_or("", |_| " :by ?r");
            let head = super::parsed(&format!("(?s :{short} ({word} ?v{ranks}))"))?;
            let head = match &of_all {
                Some(_) => super::placed(head, "s", &everything()?),
                None => head,
            };
            let head = Syntax::Map(vec![(Syntax::Reference(String::new()), head)]);
            lifted.claims.push(claim);
            lifted.rules.push(Syntax::Application(
                Box::new(Syntax::Reference("deduce".into())),
                Parameters {
                    items: vec![Syntax::Map(vec![
                        (crate::phase::keyword("when"), Syntax::Map(when.collect())),
                        (crate::phase::keyword("assert"), head),
                    ])],
                    terms: Default::default(),
                },
            ));
        }
        let folding = Folding {
            subject: match &of_all {
                Some(_) => everything()?,
                None => Syntax::Variable(subject.clone()),
            },
            out: name.clone(),
            word,
            folded: short,
            grouped: !self.one.elects(),
        };
        match folding.grouped {
            true => folding.group(name, ""),
            false => Ok(vec![folding.read(name)?]),
        }
    }

    /// The type of what is elected among what `hung` finds, by the claim it is
    /// read of.
    fn kind(&self, hung: &Premises, relations: &Relations) -> String {
        let read = hung.iter().find_map(|at| {
            let (_, relation, value) = fact_parts(self.written[*at])?;
            let whole = matches!(&value, Syntax::Variable(held) if *held == self.one.of);
            let claim = relations.claims(relation.as_label()?).first()?;
            whole.then(|| claim.value.form().to_string())
        });
        read.unwrap_or_else(|| "any".into())
    }

    /// The one read that says it, `(?l :list/item* (word ?n))`.
    fn read(&self, read: &Syntax, relations: &Relations) -> Option<Syntax> {
        let one = self.one;
        // What it is taken by is read beside it.
        if one.by.is_some() {
            return None;
        }
        if !one.elects() {
            return of_one_read(read, one, &said(one.word));
        }
        // A read elects among the values of a relation that holds several.
        let (_, relation, value) = fact_parts(read)?;
        let several = relation.as_label().is_some_and(|name| name.ends_with('*'));
        if !several || !matches!(value, Syntax::Variable(_)) {
            return None;
        }
        match self.in_any_layer(read) {
            true => self.across(read, relations),
            false => of_one_read(read, one, one.word),
        }
    }

    /// Whether `read` is `:in _`, or in a layer that nothing else names.
    fn in_any_layer(&self, read: &Syntax) -> bool {
        match applied_layer(read) {
            Some(Syntax::Blank) => true,
            Some(Syntax::Variable(layer)) => {
                let mut named = Vec::new();
                for premise in self.written {
                    premise.variables(&mut named);
                }
                !self.root.contains(layer)
                    && named.iter().filter(|held| *held == layer).count() == 1
            }
            _ => false,
        }
    }

    /// `read` of any layer, electing among what all of them hold, which the
    /// primitive form alone says: `(max ?n)` in a read `:in _` elects in each.
    fn across(&self, read: &Syntax, relations: &Relations) -> Option<Syntax> {
        let (Some(of), relation, _) = fact_parts(read)? else {
            return None;
        };
        let claims = relations.claims(relation.as_label()?);
        let [claim] = claims else {
            return None;
        };
        let (word, kind, name) = (self.one.word, claim.value.form(), &self.one.name);
        let is = match kind.to_string().as_str() {
            "any" => Syntax::Variable(name.clone()),
            _ => Syntax::Application(
                Box::new(kind),
                Parameters {
                    items: vec![Syntax::Variable(name.clone())],
                    terms: Default::default(),
                },
            ),
        };
        let fact = Syntax::Map(vec![
            (keyword("the"), keyword(&claim.the)),
            (keyword("of"), of.clone()),
            (keyword("is"), is),
        ]);
        let claims = Syntax::Reference(format!("claim-{word}"));
        Some(Syntax::Application(
            Box::new(Syntax::Blank),
            Parameters {
                items: vec![claims, fact],
                terms: Default::default(),
            },
        ))
    }

    /// A premise that gives `name` a value that is no entity, with its type.
    fn no_entity(&self, name: &str, relations: &Relations) -> Option<(String, String)> {
        let others: Vec<&Syntax> = (self.written.iter().copied())
            .filter(|premise| names_a_gather(premise).is_none())
            .collect();
        if told_as(name, &others, relations, &|kind| kind == "entity").is_some() {
            return None;
        }
        told_as(name, &others, relations, &|kind| kind != "entity")
    }

    /// The premises that read the count.
    fn saying(&self) -> Vec<&Syntax> {
        let says = |at: &usize| self.names[*at].contains(&self.one.name);
        let read = (0..self.written.len())
            .filter(says)
            .map(|at| self.written[at]);
        read.filter(|premise| names_a_gather(premise).is_none())
            .collect()
    }

    /// `group` without what the rest of it has one value of.
    fn least(&self, group: Names, first: &Premises) -> Names {
        let subjects: Names = (self.written.iter())
            .filter_map(|premise| match fact_parts(premise)? {
                (Some(Syntax::Variable(subject)), ..) => Some(subject.clone()),
                _ => None,
            })
            .collect();
        let mut least = group.clone();
        let (entities, values): (Vec<&String>, Vec<&String>) =
            group.iter().partition(|name| subjects.contains(*name));
        for name in values.into_iter().chain(entities) {
            let mut others = least.clone();
            others.remove(name);
            if self.determined(others.clone(), first).0.contains(name) {
                least = others;
            }
        }
        least
    }

    /// What `known` have one value of, and they themselves, and the premises that
    /// say so, those among `first` before others, each with what it adds.
    fn determined(&self, known: Names, first: &Premises) -> (Names, Vec<(usize, Names)>) {
        determined(self.written, &self.one.name, known, first)
    }
}

/// [`Asked::determined`] by the premises `written` that don't name `but`.
fn determined(
    written: &[&Syntax],
    but: &str,
    mut known: Names,
    first: &Premises,
) -> (Names, Vec<(usize, Names)>) {
    let others = (0..written.len()).filter(|at| !first.contains(at));
    let order: Vec<usize> = first.iter().copied().chain(others).collect();
    let mut said = Vec::new();
    loop {
        let before = known.len();
        for at in &order {
            let premise = written[*at];
            if names_it(premise, but) {
                continue;
            }
            let Some((Some(subject), relation, value)) = fact_parts(premise) else {
                continue;
            };
            let single = relation.as_label().is_some_and(|name| !name.ends_with('*'))
                && !matches!(value, Syntax::Map(_));
            let of_known = super::names(subject)
                .iter()
                .all(|name| known.contains(name));
            if single && of_known && crate::phase::applied_layer(premise).is_none() {
                let gives: Names = super::names(&value).into_iter().collect();
                let gives: Names = gives.difference(&known).cloned().collect();
                known.extend(gives.iter().cloned());
                if !gives.is_empty() {
                    said.push((*at, gives));
                }
            }
        }
        if known.len() == before {
            return (known, said);
        }
    }
}

/// Whether the record of `head`, whose field `?rank` picks by, `{:age ?age :name
/// ?title}` of `(max ?age)`, shows beside it only what `written` say one value of
/// for what the head is of: then the record picked whole says what the field
/// gathered alone does.
pub(crate) fn picks_whole(head: &Syntax, rank: &str, written: &[Syntax]) -> bool {
    let written: Vec<&Syntax> = written.iter().collect();
    elects_alone(std::slice::from_ref(head), rank, &written)
}

/// Whether the one fact of `heads` shows `name` once, in a part of its value: a
/// field of a record or an item of a list, however deep.
fn is_part(heads: &[Syntax], name: &str) -> bool {
    fn places(value: &Syntax, name: &str, whole: bool) -> usize {
        match value {
            Syntax::Variable(held) if held == name && !whole => 1,
            // An entry under a key that is read has a fact of its own, which
            // gathers nothing.
            Syntax::Map(entries)
                if whole
                    && !(entries.iter()).all(|(key, _)| matches!(key, Syntax::Reference(_))) =>
            {
                0
            }
            Syntax::Map(entries) => {
                // Nor does markup in a record.
                let held = entries.iter().map(|(key, held)| match key {
                    Syntax::Reference(key) if key == "html" => 0,
                    _ => places(held, name, false),
                });
                held.sum()
            }
            Syntax::Tuple(items) => items.iter().map(|item| places(item, name, false)).sum(),
            _ => 0,
        }
    }
    let [head] = heads else {
        return false;
    };
    let facts = match head.applies() {
        Some("deduce") => head.operand().map_or(&[][..], |operand| &operand.items),
        _ => std::slice::from_ref(head),
    };
    let [fact] = facts else {
        return false;
    };
    let named = super::names(fact)
        .iter()
        .filter(|held| *held == name)
        .count();
    fact_parts(fact).is_some_and(|(.., value)| named == 1 && places(&value, name, true) == 1)
}

/// Whether `name`, the greatest or the least of some, can be said in its place
/// in `heads`. A head that elects takes all it shows of the one it elects, so
/// what stands beside `name` there has to be one value of what the head is of.
fn elects_alone(heads: &[Syntax], name: &str, written: &[&Syntax]) -> bool {
    let facts = |head: &Syntax| match head.applies() {
        Some("deduce" | "assert") => (head.operand())
            .map(|operand| operand.items.clone())
            .unwrap_or_default(),
        _ => vec![head.clone()],
    };
    let facts: Vec<Syntax> = heads.iter().flat_map(facts).collect();
    let [head] = facts.as_slice() else {
        return false;
    };
    let Some((Some(subject), _, value)) = fact_parts(head) else {
        return false;
    };
    // A head elects by its whole value or by a field of it.
    let is = |held: &Syntax| matches!(held, Syntax::Variable(held) if held == name);
    let field = |value: &Syntax| match value {
        // An entry of a collection, under a key that is found or that is no
        // name, elects nothing.
        Syntax::Map(entries) => {
            entries.iter().any(|(_, held)| is(held))
                && (entries.iter()).all(|(key, _)| matches!(key, Syntax::Reference(_)))
        }
        _ => false,
    };
    if !is(&value) && !field(&value) {
        return false;
    }
    let shown = super::names(head);
    let layer = crate::phase::applied_layer(head);
    let of = std::iter::once(subject).chain(layer);
    let of: Names = of.flat_map(super::names).collect();
    let (held, _) = determined(written, name, of, &Premises::new());
    shown.iter().filter(|held| *held == name).count() == 1
        && (shown.iter()).all(|shown| shown == name || held.contains(shown))
}

/// The entity a gather of all there are is said of.
fn everything() -> Result<Syntax, Error> {
    Ok(Syntax::Constant(crate::syntax::entity("gather:all")?))
}

/// `read`, `(?l :list/item* ?t)`, folded by `word`, `(?l :list/item* (word
/// ?n))`, where what `one` gathers is its whole value.
fn of_one_read(read: &Syntax, one: &Named, word: &str) -> Option<Syntax> {
    let (Some(_), _, value) = fact_parts(read)? else {
        return None;
    };
    if one.by.is_some() {
        return None;
    }
    let whole = |value: &Syntax| matches!(value, Syntax::Variable(held) if *held == one.of);
    let whole = match &value {
        Syntax::Map(entries) if entries.len() == 1 => {
            matches!(entries[0].0, Syntax::Blank | Syntax::Constant(_)) && whole(&entries[0].1)
        }
        other => whole(other),
    };
    let gather = applied(word, Syntax::Variable(one.name.clone()));
    whole.then(|| placed(read.clone(), &one.of, &gather))
}

fn shown(name: &str, word: &str, of: &str) -> String {
    format!("?{name} = ({word} ?{of})")
}

/// The word a read says a fold by, which no author writes: `(?l :list/item*
/// (syntax.form/count ?n))`.
pub(crate) fn said(word: &str) -> String {
    format!("{READ}{word}")
}

/// What [`said`] puts before a word.
pub(super) const READ: &str = "syntax.form/";

fn applied(word: &str, held: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(Syntax::Reference(word.to_string())),
        Parameters {
            items: vec![held],
            terms: Default::default(),
        },
    )
}

/// `rule`, a rule about syntax as its author writes it, with each count or set
/// it names, `(?f :app/part* ?p) (?ps = (distinct ?p))`, said in the read that
/// finds what is gathered, `(?f :app/part* (distinct ?ps))`. That is how such a
/// rule is stored, and no author writes it ([`misspelled`]).
#[cfg(feature = "repository")]
pub(crate) fn as_stored(rule: &Syntax) -> Result<Syntax, Error> {
    if let Syntax::Said(form, said) = rule {
        return Ok(Syntax::Said(Box::new(as_stored(form)?), said.clone()));
    }
    let Some(operand) = rule.operand() else {
        return Ok(rule.clone());
    };
    let mut operand = operand.clone();
    let of_map = super::when(&operand).is_some();
    let mut premises = premises_in(&operand);
    let gathers: Vec<(Syntax, Named)> = (premises.iter())
        .filter_map(|premise| Some((premise.clone(), names_a_gather(premise)?)))
        .collect();
    if gathers.is_empty() {
        return Ok(rule.clone());
    }
    for (written, one) in &gathers {
        premises.retain(|premise| premise != written);
        let finds = |premise: &Syntax| {
            premise.applies() != Some("deduce") && super::names(premise).contains(&one.of)
        };
        let found: Vec<usize> = (0..premises.len())
            .filter(|at| finds(&premises[*at]))
            .collect();
        let read = match found.as_slice() {
            [only] => of_one_read(&premises[*only], one, one.word),
            _ => None,
        };
        let (Some(read), [only]) = (read, found.as_slice()) else {
            return Err(Error::Unsupported(format!(
                "{written} gathers ?{of} of more than one read: in a rule about syntax, what is \
                 gathered is the value of one read, `(?form :app/part* ?{of})`, and no other \
                 premise says anything of it; conclude the ones that are meant by a rule of \
                 their own",
                of = one.of
            )));
        };
        premises[*only] = read;
    }
    match of_map {
        true => {
            let when = premises
                .into_iter()
                .map(|premise| (Syntax::Reference(String::new()), premise));
            if let Some(held) = super::when_mut(&mut operand) {
                *held = Syntax::Map(when.collect());
            }
        }
        false => operand.items = premises,
    }
    let Syntax::Application(operator, _) = rule else {
        return Ok(rule.clone());
    };
    Ok(Syntax::Application(operator.clone(), operand))
}

/// The refusal of the first read of `rule`, a rule about syntax as a document
/// writes it, that says a count or a set as [`as_stored`] does.
#[cfg(feature = "repository")]
pub(crate) fn misspelled(rule: &Syntax) -> Option<Error> {
    premises_in(rule.bare().operand()?)
        .iter()
        .find_map(|premise| {
            let negated = match (premise.applies(), premise.operand()) {
                (Some("unless"), Some(negated)) => negated.items.as_slice(),
                _ => std::slice::from_ref(premise),
            };
            negated.iter().find_map(super::unnamed_gather)
        })
}

/// The premises of the rule `operand` is of, with the heads of one that is
/// not written as a map.
#[cfg(feature = "repository")]
fn premises_in(operand: &Parameters) -> Vec<Syntax> {
    match super::when(operand) {
        Some(when) => super::members(when),
        None => operand.items.clone(),
    }
}

/// `premises`, of a rule about syntax as it is stored, as its author writes
/// them ([`as_stored`]).
#[cfg(feature = "repository")]
pub(crate) fn as_authored(premises: Vec<Syntax>) -> Vec<Syntax> {
    let mut taken: Vec<String> = premises.iter().flat_map(super::names).collect();
    let mut written = Vec::new();
    for premise in premises {
        let Some((read, each, term)) = super::apart(&premise, &taken) else {
            written.push(premise);
            continue;
        };
        taken.push(each);
        written.extend([read, term]);
    }
    written
}

/// `rule`, a rule about syntax lowered to one over data and held head first,
/// with what a read gathers said by the word no author writes ([`said`]).
#[cfg(feature = "repository")]
pub(crate) fn as_lowered(rule: Syntax) -> Syntax {
    let Syntax::Application(operator, mut operand) = rule else {
        return rule;
    };
    // The first is the head, where the word means what it always does.
    for premise in operand.items.iter_mut().skip(1) {
        for word in ["count", "distinct", "max", "min"] {
            let gathers = fact_parts(premise)
                .filter(|(_, _, value)| wrapped(value, word).is_some())
                .map(|(_, _, value)| value);
            if let Some(value) = gathers
                && let Some(held) = wrapped(&value, word)
            {
                let told = applied(&said(word), held.clone());
                *premise = super::replaced_in(premise, &value, &told);
            }
        }
    }
    Syntax::Application(operator, operand)
}

/// The read `premise` of a relation a gather is worked out under, `(?p
/// :fold-6ybk…/max ?n)`, as `(?n = (max …))`.
pub(crate) fn told_of(premise: &Syntax) -> Option<Syntax> {
    let (_, relation, value) = fact_parts(premise)?;
    let word = super::folded_word(relation.as_label()?)?;
    let made = applied(word, Syntax::Reference("…".into()));
    Some(Syntax::Application(
        Box::new(value),
        Parameters {
            items: vec![Syntax::Reference("=".into()), made],
            terms: Default::default(),
        },
    ))
}

/// Whether `premise` gives what it names a value.
pub(crate) fn binds(premise: &Syntax) -> bool {
    premise.applies() != Some("unless")
        && !formula_parts(premise).is_some_and(|(_, name, _)| super::comparison(name))
}

/// Whether every `name` in `head` stands where a value is shown, so that what
/// is gathered can be said in its place.
fn shows(head: &Syntax, name: &str) -> bool {
    match fact_parts(head) {
        Some((subject, relation, value)) => {
            !subject.is_some_and(|subject| names_it(subject, name))
                && !names_it(relation, name)
                && shows_in(&value, name)
        }
        None if matches!(head.applies(), Some("deduce" | "assert")) => {
            let facts = head.operand().map_or(&[][..], |operand| &operand.items);
            facts.iter().all(|fact| shows(fact, name))
        }
        None => !names_it(head, name),
    }
}

fn names_it(tree: &Syntax, name: &str) -> bool {
    super::names(tree).iter().any(|held| held == name)
}

/// [`shows`] of a value. What a form or an event holds is no place for one.
pub(crate) fn shows_in(tree: &Syntax, name: &str) -> bool {
    if !names_it(tree, name) {
        return true;
    }
    if let Some(rows) = crate::pattern::rest_of(tree) {
        return shows_in(rows, name);
    }
    match tree {
        Syntax::Variable(_) => true,
        Syntax::Tuple(items) => items.iter().all(|item| shows_in(item, name)),
        Syntax::Map(entries) => {
            (entries.iter()).all(|(key, value)| !names_it(key, name) && shows_in(value, name))
        }
        // The rows of a spread.
        _ => match wrapped(tree, "distinct") {
            Some(row @ (Syntax::Tuple(_) | Syntax::Map(_))) => shows_in(row, name),
            _ => false,
        },
    }
}

/// `head` with `gather` in each place it shows `name`.
fn placed_in(head: &Syntax, name: &str, gather: &Syntax) -> Syntax {
    let replaced = std::iter::once((name.to_string(), gather.clone())).collect();
    crate::pattern::replaced(head, &replaced)
}

/// `head` with what `one` names elected in the place that shows its name.
fn elected_in(head: &Syntax, one: &Named, whole: bool) -> Syntax {
    let of = Syntax::Variable(one.of.clone());
    let value = fact_parts(head).map(|(_, _, value)| value);
    match value {
        Some(record @ Syntax::Map(_)) if whole || one.by.is_some() => {
            let picked = placed_in(&record, &one.name, &of);
            let by = one.by.clone().unwrap_or_else(|| one.of.clone());
            let elects = Syntax::Application(
                Box::new(Syntax::Reference(one.word.into())),
                Parameters {
                    items: vec![picked, crate::phase::keyword("by"), Syntax::Variable(by)],
                    terms: Default::default(),
                },
            );
            super::replaced_in(head, &record, &elects)
        }
        _ => placed_in(head, &one.name, &one.gather()),
    }
}

/// Into `into`, what `tree`, a head, names plainly, and into `gathered` what
/// each count, set, greatest and least of it is made of. What a row of a page
/// shows is of something, `(?t :todo/title ?title)`: the row is of `?t` too.
fn plain(
    tree: &Syntax,
    row: bool,
    premises: &[&Syntax],
    into: &mut Names,
    gathered: &mut Vec<Names>,
) {
    let folds = |word: &str| crate::primitive::FOLDS.contains(&word);
    if Gather::written(tree).is_some() || tree.applies().is_some_and(folds) {
        gathered.push(super::names(tree).into_iter().collect());
        return;
    }
    if let Some(rows) = crate::pattern::rest_of(tree) {
        return plain(rows, true, premises, into, gathered);
    }
    match tree {
        Syntax::Variable(name) => {
            into.insert(name.clone());
            if row {
                into.extend(holders(name, premises));
            }
        }
        Syntax::Application(operator, operand) => {
            plain(operator, row, premises, into, gathered);
            let parts = operand.items.iter().chain(operand.terms.values());
            parts.for_each(|part| plain(part, row, premises, into, gathered));
        }
        Syntax::Tuple(items) => {
            (items.iter()).for_each(|item| plain(item, row, premises, into, gathered));
        }
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            plain(key, row, premises, into, gathered);
            plain(value, row, premises, into, gathered);
        }),
        _ => {}
    }
}

/// What `name` is read of, one value each.
fn holders(name: &str, premises: &[&Syntax]) -> Names {
    let holder = |premise: &&Syntax| {
        let (Some(Syntax::Variable(subject)), relation, value) = fact_parts(premise)? else {
            return None;
        };
        let one = !relation.as_label()?.ends_with('*');
        let holds = matches!(&value, Syntax::Variable(held) if held == name);
        (one && holds).then(|| subject.clone())
    };
    premises.iter().filter_map(holder).collect()
}
