//! The order of a choice's cases, which is the one they are written in.
//!
//! `#[:open :doing :done]` ranks its cases, the least first, so `(max ?s)` of
//! such a `?s` is `:done` where one is, and `(?s > :open)` holds of `:doing`.
//! Dialog-DB knows a case as the entity its keyword is and orders those by
//! their names, so a form that ranks a choice is read as one that ranks the
//! place of each case. A condition beside the others says the place, and what
//! ranked the case ranks that:
//!
//! ```clj
//! (?t :todo/state ?s) (?s > :open)
//! ; is read as
//! (?t :todo/state ?s) (?rank > 0)
//! ({:of [[0 :open] [1 :doing] [2 :done]]} collection-member [?rank ?s])
//! ```
//!
//! A rule is stored so, with the order it was written by: a case the concept
//! gets later ranks in it once it is applied again. It is shown as it was
//! written ([`written`]).

use std::collections::{BTreeMap, BTreeSet};
use std::iter;

use super::claim::{Cases, Relations, Type};
use super::closure::equated;
use super::fold::{self, HEAD_FOLDS, Premises, names_a_gather};
use super::optional::{self, missing};
use super::view::{Bound, types_written};
use super::{
    Refusal, apply, apply_parts, concluded, fact_parts, formula_parts, is_data, is_fact, keyword,
    listing, member, wrapped,
};
use crate::Error;
use crate::pattern::rest_of;
use crate::primitive::listed;
use crate::syntax::{Parameters, Syntax};
use crate::view::shape::ShapeError;
use crate::written::{Path, Segment};

/// The formula a rank is read by.
const MEMBER: &str = "collection-member";

/// What an order is asked by.
const COMPARISONS: [&str; 4] = ["<", "<=", ">", ">="];

/// Whether `tree` ranks a variable by anything that may be a choice, a cheap
/// question before the types are asked.
pub(crate) fn ranks(tree: &Syntax) -> bool {
    if is_data(tree) {
        return false;
    }
    if elected(tree).is_some() || keyed(tree).is_some() {
        return true;
    }
    if let Some((one, _, other)) = compared(tree) {
        let may = |side: &Syntax| matches!(side, Syntax::Variable(_)) || side.as_label().is_some();
        return may(one) && may(other);
    }
    match tree {
        Syntax::Application(operator, operand) => {
            ranks(operator)
                || operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .any(ranks)
        }
        Syntax::Tuple(items) => items.iter().any(ranks),
        Syntax::Map(entries) => (entries.iter()).any(|(key, value)| ranks(key) || ranks(value)),
        _ => false,
    }
}

/// The word, the variable and, of `(max ?x :by ?rank)`, what is taken by it.
fn elected(tree: &Syntax) -> Option<(&'static str, &str, Option<&Syntax>)> {
    let word = HEAD_FOLDS
        .into_iter()
        .find(|word| tree.applies() == Some(*word))?;
    let (by, of) = match listed(tree) {
        Some((of, by)) => (by, Some(of)),
        None => (wrapped(tree, word)?, None),
    };
    match by {
        Syntax::Variable(name) => Some((word, name, of)),
        _ => None,
    }
}

/// The sides of `(?a < ?b)` and what compares them.
fn compared(tree: &Syntax) -> Option<(&Syntax, &str, &Syntax)> {
    formula_parts(tree).filter(|(_, name, _)| COMPARISONS.contains(name))
}

/// The key and the row of `... (list ROW :by ?at)`, which is read as `{?at ROW}`
/// after the `...`.
fn keyed(tree: &Syntax) -> Option<(&str, &Syntax)> {
    match rest_of(tree)? {
        Syntax::Map(entries) => match entries.as_slice() {
            [(Syntax::Variable(key), row)] => Some((key, row)),
            _ => None,
        },
        _ => None,
    }
}

/// `tree`, whose premises are `premises`, with each choice it ranks ranked by
/// the place of its case. `None` where it ranks none.
///
/// The types are what the claims say ([`types_written`]). What a concept no
/// claim is written for concludes is not asked, since its definitions come in
/// any order and more may follow.
pub(crate) fn ranked(
    tree: &Syntax,
    premises: &[Syntax],
    relations: &Relations,
    display: &dyn Fn(&str) -> bool,
) -> Result<Option<Syntax>, Refusal> {
    let Some(held) = fold::premises_of(tree, display) else {
        return Ok(None);
    };
    let mut ranking = Ranking {
        premises,
        facts: apart(premises),
        part: false,
        relations,
        types: None,
        ranks: Vec::new(),
        more: Vec::new(),
        listed: false,
        given: None,
    };
    let reported = ranking.reported(tree, held)?;
    let tree = reported.as_ref().unwrap_or(tree);
    let mut made = ranking.of(tree, &Path::new(), None, None)?;
    if ranking.ranks.is_empty() && !ranking.listed {
        return Ok(None);
    }
    let mut more = ranking.more;
    more.extend(ranking.ranks.iter().map(Rank::premise));
    if let Syntax::Application(_, operand) = &mut made {
        match held {
            Premises::When => {
                if let Some(Syntax::Map(members)) = fold::when_mut(operand) {
                    members.extend(
                        more.into_iter()
                            .map(|premise| (Syntax::Reference(String::new()), premise)),
                    );
                }
            }
            Premises::Items(_) | Premises::Before => operand.items.extend(more),
        }
    }
    Ok(Some(made))
}

/// The place of the case a variable holds, in an order of them.
struct Rank {
    of: String,
    cases: Cases,
    /// How many other orders the variable is ranked in before this one.
    before: usize,
}

impl Rank {
    /// The variable of the place, which no author can write.
    fn variable(&self) -> Syntax {
        let more = "'".repeat(self.before);
        Syntax::Variable(format!("{}[rank{more}]", self.of))
    }

    /// The condition that says it.
    fn premise(&self) -> Syntax {
        let of = Syntax::Variable(self.of.clone());
        apply_parts(
            Syntax::Map(vec![(keyword("of"), table(&self.cases))]),
            MEMBER,
            Syntax::Tuple(vec![self.variable(), of]),
        )
    }
}

/// `[[0 :open] [1 :done]]`.
fn table(cases: &Cases) -> Syntax {
    let each = cases.iter().enumerate();
    Syntax::Tuple(
        each.map(|(at, case)| Syntax::Tuple(vec![number(at), keyword(case)]))
            .collect(),
    )
}

fn number(at: usize) -> Syntax {
    Syntax::Constant(dialog_corpus::Value::UnsignedInt(at as u128))
}

struct Ranking<'a> {
    premises: &'a [Syntax],
    /// The premises, each relation of a fact that says several by itself.
    facts: Vec<Syntax>,
    /// Whether what is read is a part of a value, a field of a record or an
    /// item of a list, which gathers for itself.
    part: bool,
    relations: &'a Relations,
    types: Option<BTreeMap<String, Bound>>,
    ranks: Vec<Rank>,
    /// Premises the form needs beside what it says.
    more: Vec<Syntax>,
    /// Whether a comparison was read as the list of the cases it holds for.
    listed: bool,
    /// The variables the premises give a value ([`given`]).
    given: Option<BTreeSet<String>>,
}

impl<'a> Ranking<'a> {
    /// A fact asked by itself for the greatest, `(?t :todo/state* (max ?s))`, as
    /// one that names it in a premise. `None` of any other, and where no choice
    /// is ranked so.
    fn reported(&mut self, tree: &Syntax, held: Premises) -> Result<Option<Syntax>, Refusal> {
        let (Premises::Items(0), Syntax::Application(operator, operand)) = (held, tree) else {
            return Ok(None);
        };
        let Some(read) = operand.items.first().filter(|first| is_fact(first)) else {
            return Ok(None);
        };
        let Some((subject, relation, value)) = fact_parts(read) else {
            return Ok(None);
        };
        // One value has no greatest, which is said of it below.
        if !relation.as_label().is_some_and(|name| name.ends_with('*')) {
            return Ok(None);
        }
        let Some((word, name, None)) = elected(&value) else {
            return Ok(None);
        };
        if self.choice(name, None, Some(read)).is_none() {
            return Ok(None);
        }
        let of = Syntax::Variable(name.to_string());
        let each = Syntax::Variable(format!("{name}[each]"));
        // What is gathered is of each thing, and so of a variable.
        let named = match &subject {
            Some(Syntax::Variable(_)) | None => None,
            Some(_) => Some(Syntax::Variable(format!("{name}[of]"))),
        };
        let put = |value: Syntax| {
            let mut read = read.clone();
            if let Syntax::Application(of, operand) = &mut read {
                operand.items[1] = value;
                if let Some(named) = &named {
                    **of = named.clone();
                }
            }
            read
        };
        let mut operand = operand.clone();
        operand.items[0] = put(of.clone());
        operand.items.push(put(each.clone()));
        operand
            .items
            .push(apply_parts(of, "=", apply(word, vec![each])));
        if let (Some(named), Some(subject)) = (named, subject)
            && *subject != Syntax::Blank
        {
            operand.items.push(apply_parts(named, "=", subject.clone()));
        }
        self.facts = apart(&operand.items);
        self.types = Some(types_written(&self.facts, self.relations));
        self.given = Some(given(&self.facts));
        Ok(Some(Syntax::Application(operator.clone(), operand)))
    }

    /// Whether a premise gives `name` a value. The condition that says the
    /// place of a case would give one that none gives each case in turn, so
    /// such a name is not ranked, and is refused as it is where it is a number.
    fn is_given(&mut self, name: &str) -> bool {
        let facts = &self.facts;
        let given = self.given.get_or_insert_with(|| given(facts));
        given.contains(name)
    }

    /// The choice of several cases that `name`, which a premise gives a value,
    /// is one of, where it stands in the `unless` of `absent` or in `fact`.
    fn choice(
        &mut self,
        name: &str,
        absent: Option<&Parameters>,
        fact: Option<&Syntax>,
    ) -> Option<Cases> {
        if !self.is_given(name) {
            return None;
        }
        let (facts, relations) = (&self.facts, self.relations);
        let all = self
            .types
            .get_or_insert_with(|| types_written(facts, relations));
        let own = match absent {
            Some(absent) => {
                let within = [facts.as_slice(), &apart(&absent.items)].concat();
                Some(types_written(&within, relations))
            }
            None => None,
        };
        let read = own.as_ref().unwrap_or(all).get(name).and_then(choice_of);
        // The greatest of some cases is one of them.
        let of = facts.iter().filter_map(names_a_gather);
        let of = of
            .filter(|gather| gather.name == name && HEAD_FOLDS.contains(&gather.word))
            .find(|gather| gather.of != name)
            .map(|gather| gather.of.to_string());
        if let (None, Some(of)) = (&read, of) {
            return self.choice(&of, absent, None);
        }
        let facts = &self.facts;
        // What a fact concludes is a case its concept lists, whatever it is
        // read as.
        read.or_else(|| {
            let tied = facts.iter().filter(|it| equated(it).is_some());
            let said: Vec<Syntax> = iter::once(concluded(fact?)).chain(tied.cloned()).collect();
            types_written(&said, relations)
                .get(name)
                .and_then(choice_of)
        })
    }

    /// Why `tree` can't rank `name`, one of `cases`: they are written where it is
    /// read in another order than its concept's or than beside another read of
    /// it, or there is no order.
    fn no_order(&self, tree: &Syntax, name: &str, cases: &Cases) -> Error {
        let mut written = Vec::new();
        let bare: Vec<Syntax> = (self.facts.iter())
            .map(|fact| unlisted(fact, name, &mut written))
            .collect();
        let types = types_written(&bare, self.relations);
        let held = types.get(name).and_then(choice_of);
        let orders: Vec<&Cases> = written.iter().chain(&held).collect();
        for (at, one) in orders.iter().enumerate() {
            if let Some(other) = orders[at + 1..].iter().find(|other| !one.agrees(other)) {
                let form = |cases: &Cases| Type::Enum(cases.clone()).form().to_string();
                return Error::RankedApart(tree.to_string(), form(one), form(other));
            }
        }
        unranked(tree, name, cases)
    }

    /// Whether `name` may hold a case though no choice says so.
    fn is_open(&self, name: &str) -> bool {
        let case = |kind: &Type| match kind {
            Type::Keyword | Type::Enum(_) => true,
            Type::Word(word) => matches!(word.as_str(), "any" | "entity"),
            _ => false,
        };
        match self.types.as_ref().and_then(|types| types.get(name)) {
            Some(Bound::Typed(kind)) => case(kind),
            Some(Bound::All(kinds)) => kinds.iter().all(case),
            _ => true,
        }
    }

    /// Whether `side` is a variable that may have no value.
    fn is_missing(&self, side: &Syntax) -> bool {
        let Syntax::Variable(name) = side else {
            return false;
        };
        missing(&self.facts.iter().collect::<Vec<_>>()).contains(name)
    }

    /// Refuses `tree`, which takes or orders by `name`, where that may have no
    /// value.
    fn is_there(&self, tree: &Syntax, name: &str) -> Result<(), Error> {
        match self.is_missing(&Syntax::Variable(name.to_string())) {
            true => Err(Error::Refused(format!(
                "{tree} goes by the place of ?{name} in its choice, and ?{name} may have no \
                 value: read it without `(option …)`"
            ))),
            false => Ok(()),
        }
    }

    /// The variable of the place `name` has in `cases`.
    fn rank(&mut self, name: &str, cases: &Cases) -> Syntax {
        let of_it = || self.ranks.iter().filter(|rank| rank.of == name);
        if let Some(known) = of_it().find(|rank| rank.cases == *cases) {
            return known.variable();
        }
        let rank = Rank {
            of: name.to_string(),
            cases: cases.clone(),
            before: of_it().count(),
        };
        let variable = rank.variable();
        self.ranks.push(rank);
        variable
    }

    /// `tree`, which stands `at`, with what it ranks ranked by its place.
    fn of(
        &mut self,
        tree: &Syntax,
        at: &Path,
        absent: Option<&Parameters>,
        fact: Option<&Syntax>,
    ) -> Result<Syntax, Refusal> {
        if is_data(tree) || !ranks(tree) {
            return Ok(tree.clone());
        }
        let under = |segment: Segment| {
            let mut path = at.clone();
            path.push(segment);
            path
        };
        if compared(tree).is_some() {
            return self
                .comparison(tree, absent)
                .map_err(|error| (at.clone(), error));
        }
        // What gathers under `unless` or in a read is refused as such.
        let reads = |fact: &Syntax| self.premises.contains(fact);
        if elected(tree).is_some() && (absent.is_some() || fact.is_some_and(reads)) {
            return Ok(tree.clone());
        }
        if let Some((word, name, of)) = elected(tree) {
            let Some(cases) = self.choice(name, None, fact) else {
                return Ok(tree.clone());
            };
            if !cases.is_ranked() {
                return Err((at.clone(), self.no_order(tree, name, &cases)));
            }
            self.is_there(tree, name)
                .map_err(|error| (at.clone(), error))?;
            let of = of.cloned().unwrap_or(Syntax::Variable(name.to_string()));
            let rank = self.rank(name, &cases);
            let taken = apply(word, vec![of, keyword("by"), rank]);
            if !self.part {
                return Ok(taken);
            }
            // A part gathers for itself: it is named, and a premise says it.
            let named = Syntax::Variable(format!("{name}[{word}{}]", self.more.len()));
            self.more.push(apply_parts(named.clone(), "=", taken));
            return Ok(named);
        }
        if let Some((name, row)) = keyed(tree) {
            let key = match self.choice(name, None, None) {
                Some(cases) if !cases.is_ranked() => {
                    return Err((at.clone(), self.no_order(tree, name, &cases)));
                }
                Some(cases) => {
                    self.is_there(tree, name)
                        .map_err(|error| (at.clone(), error))?;
                    self.rank(name, &cases)
                }
                None => Syntax::Variable(name.to_string()),
            };
            let row = self.of(row, at, absent, fact)?;
            // As it was written, `... (list ?row :by ?at)`.
            let Syntax::Application(operator, _) = tree else {
                return Ok(tree.clone());
            };
            let items = vec![Syntax::Map(vec![(key, row)])];
            let terms = Default::default();
            return Ok(Syntax::Application(
                operator.clone(),
                Parameters { items, terms },
            ));
        }
        let fact = is_fact(tree).then_some(tree).or(fact);
        if let Some(whole) = self.record(tree, at)? {
            return Ok(whole);
        }
        Ok(match tree {
            Syntax::Application(operator, operand) => {
                let absent = match tree.applies() {
                    Some("unless") => Some(operand),
                    _ => absent,
                };
                let mut made = Parameters::default();
                for (item, part) in operand.items.iter().enumerate() {
                    let at = under(Segment::Item(item));
                    made.items.push(self.of(part, &at, absent, fact)?);
                }
                for (name, term) in &operand.terms {
                    let at = under(Segment::Term(name.clone()));
                    let term = self.of(term, &at, absent, fact)?;
                    made.terms.insert(name.clone(), term);
                }
                let operator = self.of(operator, &under(Segment::Operator), absent, fact)?;
                Syntax::Application(Box::new(operator), made)
            }
            Syntax::Tuple(_) | Syntax::Map(_)
                if fact.is_some_and(|fact| !reads(fact)) && !self.part =>
            {
                self.part = true;
                let made = self.of(tree, at, absent, fact);
                self.part = false;
                made?
            }
            Syntax::Tuple(items) => {
                let each = items.iter().enumerate();
                let each = each
                    .map(|(item, part)| self.of(part, &under(Segment::Item(item)), absent, fact));
                Syntax::Tuple(each.collect::<Result<_, _>>()?)
            }
            Syntax::Map(entries) => {
                let mut made = Vec::with_capacity(entries.len());
                for (entry, (key, value)) in entries.iter().enumerate() {
                    let value = self.of(value, &under(Segment::Value(entry)), absent, fact)?;
                    made.push((key.clone(), value));
                }
                Syntax::Map(made)
            }
            other => other.clone(),
        })
    }

    /// `fact`, where a rule concludes a record with the greatest in one field of
    /// it, `{:state (max ?s) :title ?t}`, as the one that takes the whole record
    /// by the rank of that field, which is the same where every other field holds
    /// one value. `None` of any other, and refused where one holds several.
    fn record(&mut self, fact: &Syntax, at: &Path) -> Result<Option<Syntax>, Refusal> {
        if !is_fact(fact) || self.premises.contains(fact) {
            return Ok(None);
        }
        let Some((_, relation, value)) = fact_parts(fact) else {
            return Ok(None);
        };
        let Syntax::Map(fields) = &value else {
            return Ok(None);
        };
        if fields.iter().any(|(key, _)| member(key).is_none()) {
            return Ok(None);
        }
        let mut by = fields
            .iter()
            .enumerate()
            .filter_map(|(at, (_, held))| Some((at, elected(held)?)));
        let (Some((field, (word, name, None))), None) = (by.next(), by.next()) else {
            return Ok(None);
        };
        let Some(cases) = self.choice(name, None, Some(fact)) else {
            return Ok(None);
        };
        if !cases.is_ranked() {
            return Err((at.clone(), self.no_order(&fields[field].1, name, &cases)));
        }
        let mut whole = fields.clone();
        whole[field].1 = Syntax::Variable(name.to_string());
        // That is the record taken whole only where the other fields hold one
        // value each, and where none of them gathers.
        let beside = (whole.iter().enumerate()).filter(|(at, _)| *at != field);
        let beside: Vec<&(Syntax, Syntax)> = beside.map(|(_, entry)| entry).collect();
        if beside.iter().any(|(_, held)| gathers(held)) {
            return Ok(None);
        }
        if !fold::picks_whole(
            &put(fact, &value, &Syntax::Map(whole.clone())),
            name,
            self.premises,
        ) {
            if relation.as_label().is_some_and(|name| name.contains('*')) {
                return Ok(None);
            }
            let several = beside
                .iter()
                .flat_map(|(_, held)| fold::names(held))
                .find(|held| {
                    let two =
                        [name, held].map(|name| (keyword(name), Syntax::Variable(name.into())));
                    let two = put(fact, &value, &Syntax::Map(two.into()));
                    !fold::picks_whole(&two, name, self.premises)
                });
            let Some(several) = several else {
                return Ok(None);
            };
            let by = Syntax::Variable(name.to_string());
            let pick = apply(word, vec![Syntax::Map(whole), keyword("by"), by]);
            let gather = fields[field].1.to_string();
            let refused = ShapeError::Unpicked(several, gather, pick.to_string());
            return Err((at.clone(), refused.into()));
        }
        let rank = self.rank(name, &cases);
        let takes = apply(word, vec![Syntax::Map(whole), keyword("by"), rank]);
        Ok(Some(put(fact, &value, &takes)))
    }

    /// `tree`, a comparison, as one of the places of the cases it compares.
    fn comparison(&mut self, tree: &Syntax, absent: Option<&Parameters>) -> Result<Syntax, Error> {
        let Some((one, word, other)) = compared(tree) else {
            return Ok(tree.clone());
        };
        let mut given = |side: &Syntax| match side {
            Syntax::Variable(name) => self.is_given(name),
            _ => true,
        };
        if !given(one) || !given(other) {
            return Ok(tree.clone());
        }
        let mut choice = |side: &Syntax| match side {
            Syntax::Variable(name) => self.choice(name, absent, None),
            _ => None,
        };
        let cases = match (choice(one), choice(other)) {
            (None, None) => return Ok(tree.clone()),
            (Some(cases), None) | (None, Some(cases)) => cases,
            (Some(cases), Some(others)) => {
                let apart = || {
                    let said = |cases: &Cases| Type::Enum(cases.clone()).form().to_string();
                    Error::RankedApart(tree.to_string(), said(&cases), said(&others))
                };
                if !cases.agrees(&others) {
                    return Err(apart());
                }
                let same = cases.holds(&others) && others.holds(&cases);
                if same && !cases.is_ranked() || !same && others.holds(&cases) {
                    others
                } else if cases.holds(&others) {
                    cases
                } else {
                    return Err(apart());
                }
            }
        };
        let named = [one, other].into_iter().find_map(|side| match side {
            Syntax::Variable(name) => Some(name.as_str()),
            _ => None,
        });
        // What is no variable and no keyword is of another type, and so is a
        // variable that holds no keyword.
        let fits = |side: &Syntax| match side {
            Syntax::Variable(name) => self.is_open(name),
            side => side.as_label().is_some(),
        };
        if !fits(one) || !fits(other) {
            return Ok(tree.clone());
        }
        if !cases.is_ranked() {
            return Err(self.no_order(tree, named.unwrap_or_default(), &cases));
        }
        // One that may have no value has no place either, which would end the
        // row: what is not there is none of the cases refused.
        let case = |side: &Syntax| {
            side.as_label()
                .is_none_or(|case| cases.rank(case).is_some())
        };
        if absent.is_some()
            && case(one)
            && case(other)
            && [one, other].into_iter().any(|side| self.is_missing(side))
        {
            self.listed = true;
            return within(one, word, other, &cases).ok_or_else(|| {
                let choice = Type::Enum(cases.clone()).form();
                Error::Unsupported(format!(
                    "{tree} under `unless` compares two cases of {choice}, one of which may have \
                     no value: read both without `(option …)`"
                ))
            });
        }
        let mut place = |side: &Syntax| match side {
            Syntax::Variable(name) => Ok(self.rank(name, &cases)),
            side => {
                let case = side.as_label().unwrap_or_default();
                cases.rank(case).map(number).ok_or_else(|| {
                    let listed = Type::Enum(cases.clone()).form().to_string();
                    Error::NoCase(tree.to_string(), side.to_string(), listed)
                })
            }
        };
        let (one, other) = (place(one)?, place(other)?);
        Ok(apply_parts(one, word, other))
    }
}

/// `tree` with each choice written on `name`, `(#[:open :done] ?state)`, left
/// out, and into `found` those choices.
fn unlisted(tree: &Syntax, name: &str, found: &mut Vec<Cases>) -> Syntax {
    if let Some((cases, of @ Syntax::Variable(held))) = listing(tree)
        && held == name
    {
        found.push(Cases::ranked(cases.into_iter().map(str::to_string)));
        return of.clone();
    }
    let mut made = tree.clone();
    match &mut made {
        Syntax::Application(_, operand) => {
            for part in operand.items.iter_mut().chain(operand.terms.values_mut()) {
                *part = unlisted(part, name, found);
            }
        }
        Syntax::Map(entries) => {
            for (_, part) in entries {
                *part = unlisted(part, name, found);
            }
        }
        _ => {}
    }
    made
}

/// `premises` with each relation of a fact that says several, `(?t :t/name ?n
/// :t/level ?s)`, as a fact of its own.
fn apart(premises: &[Syntax]) -> Vec<Syntax> {
    let each = premises.iter().flat_map(super::resolve::members_of);
    each.map(|member| member.form).collect()
}

/// The variables `premises` give a value: those a fact, a formula or an equality
/// does ([`optional::given`]), what is gathered, and those of a form that is none
/// of these.
fn given(premises: &[Syntax]) -> BTreeSet<String> {
    let gathered = |premise: &Syntax| {
        names_a_gather(premise).map(|gather| {
            let name = Syntax::Variable(gather.name.to_string());
            apply_parts(name, "=", number(0))
        })
    };
    let premises: Vec<Syntax> = (premises.iter())
        .map(|premise| gathered(premise).unwrap_or_else(|| premise.clone()))
        .collect();
    let mut given = optional::given(&premises.iter().collect::<Vec<_>>());
    for premise in &premises {
        let known = premise.applies() == Some("unless")
            || formula_parts(premise).is_some()
            || fact_parts(premise).is_some()
            || listing(premise).is_some();
        if !known {
            given.extend(fold::names(premise));
        }
    }
    given
}

/// The cases of `cases` a comparison of a variable with one of them holds for,
/// `({:of [:done]} collection-member ?s)` of `(?s > :doing)`. `None` of two
/// variables, and of a case that is none of them.
fn within(one: &Syntax, word: &str, other: &Syntax, cases: &Cases) -> Option<Syntax> {
    let holds = |one: usize, other: usize| match word {
        "<" => one < other,
        "<=" => one <= other,
        ">" => one > other,
        _ => one >= other,
    };
    let (of, kept): (_, Vec<Syntax>) = match (one, other) {
        (Syntax::Variable(_), case) => {
            let at = cases.rank(case.as_label()?)?;
            let each = cases.iter().enumerate().filter(|(one, _)| holds(*one, at));
            (one, each.map(|(_, case)| keyword(case)).collect())
        }
        (case, Syntax::Variable(_)) => {
            let at = cases.rank(case.as_label()?)?;
            let each = cases
                .iter()
                .enumerate()
                .filter(|(other, _)| holds(at, *other));
            (other, each.map(|(_, case)| keyword(case)).collect())
        }
        _ => return None,
    };
    let list = Syntax::Map(vec![(keyword("of"), Syntax::Tuple(kept))]);
    Some(apply_parts(list, MEMBER, of.clone()))
}

/// Whether `tree` gathers anywhere in it.
fn gathers(tree: &Syntax) -> bool {
    let words = ["count", "distinct", "max", "min", "list"];
    if is_data(tree) {
        return false;
    }
    match tree {
        Syntax::Application(_, operand) => {
            tree.applies().is_some_and(|word| words.contains(&word))
                || rest_of(tree).is_some()
                || operand.items.iter().any(gathers)
        }
        Syntax::Tuple(items) => items.iter().any(gathers),
        Syntax::Map(entries) => entries.iter().any(|(_, held)| gathers(held)),
        _ => false,
    }
}

/// `fact` with `by` in the place of its value.
fn put(fact: &Syntax, value: &Syntax, by: &Syntax) -> Syntax {
    let mut fact = fact.clone();
    if let Syntax::Application(_, operand) = &mut fact
        && let Some(held) = operand.items.iter_mut().find(|item| *item == value)
    {
        *held = by.clone();
    }
    fact
}

fn unranked(tree: &Syntax, name: &str, cases: &Cases) -> Error {
    Error::Unranked(
        tree.to_string(),
        format!("?{name}"),
        Type::Enum(cases.clone()).form().to_string(),
    )
}

/// The choice of several cases `bound` says a value is one of.
fn choice_of(bound: &Bound) -> Option<Cases> {
    let kinds = match bound {
        Bound::Typed(kind) => std::slice::from_ref(kind),
        Bound::All(kinds) => kinds.as_slice(),
        _ => return None,
    };
    let choices: Vec<Type> = (kinds.iter())
        .filter(|kind| matches!(kind, Type::Enum(_)))
        .cloned()
        .collect();
    match super::claim::common(&choices)? {
        Type::Enum(cases) if cases.len() > 1 => Some(cases),
        _ => None,
    }
}

/// The variable whose place in an order of cases `place` is, by what one of
/// `premises` says.
pub(crate) fn place_of(premises: &[Syntax], place: &str) -> Option<String> {
    (premises.iter().filter_map(placed))
        .find_map(|(held, of, _)| (held == place).then(|| of.to_string()))
}

/// The variable of a place, the one it is the place of and the cases in their
/// order, where `premise` says that ([`Rank::premise`]).
pub(crate) fn placed(premise: &Syntax) -> Option<(&str, &str, Vec<&str>)> {
    let (table, output) = match premise {
        // As the shape of a page holds it.
        Syntax::Application(name, operand) if name.as_label() == Some(MEMBER) => {
            (operand.terms.get("of")?, operand.terms.get("is")?)
        }
        _ => {
            let (input, MEMBER, output) = formula_parts(premise)? else {
                return None;
            };
            match input {
                Syntax::Map(entries) => match entries.as_slice() {
                    [(key, table)] if member(key) == Some("of") => (table, output),
                    _ => return None,
                },
                table => (table, output),
            }
        }
    };
    let (Syntax::Tuple(rows), Syntax::Tuple(output)) = (table, output) else {
        return None;
    };
    let [Syntax::Variable(place), Syntax::Variable(of)] = output.as_slice() else {
        return None;
    };
    let case = |(at, row): (usize, &'_ Syntax)| match row {
        Syntax::Tuple(row) => match row.as_slice() {
            [place, _] if *place != number(at) => None,
            [_, _] => Some(()),
            _ => None,
        },
        _ => None,
    };
    rows.iter().enumerate().map(case).collect::<Option<()>>()?;
    let cases = rows.iter().map(|row| match row {
        Syntax::Tuple(row) => row.get(1)?.as_label(),
        _ => None,
    });
    Some((place, of, cases.collect::<Option<_>>()?))
}
