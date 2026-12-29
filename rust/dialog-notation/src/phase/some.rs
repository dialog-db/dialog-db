//! What `(some ?x)` skips.
//!
//! `(option ?x)` keeps going where there is no value. `(some ?x)` skips, and
//! what it skips is the smallest thing it stands in:
//!
//! - in a condition, the match, and in one under `unless` that condition;
//! - in a `count`, a `distinct` or a pick, the row for that one alone;
//! - in a row after the dots, that row;
//! - in an `(option FORM)` of a page, the form;
//! - elsewhere in a fact that a rule concludes, writes, retracts or sends,
//!   that fact.
//!
//! None of that is anything the engine doesn't say already, so once a rule is
//! checked ([`super::optional`]) each mark is taken off and what is left says
//! the same without it ([`taken`]). Most often that is the plain variable: a
//! formula, a comparison, a condition or a list has no row where one of what
//! it takes is missing. A record is built without the member, and a page
//! without the text, so there a variable that is the same value and is always
//! there stands for it, by a premise `(?some-note = ?note)`, which no row with
//! none passes. Where a whole fact is skipped, the premise that reads the
//! value reads it plainly.
//!
//! The rule is stored as what is left, so what stands here is a stored format.

use std::collections::{BTreeMap, BTreeSet};

use super::core::{Core, Kind, Member};
use super::optional::{Folded, How, PAGE, may_miss, plain, present_in};
use super::place::Places;
use super::primitive::{Definition, Premise};
use super::{SOME, apply, fact_parts, formula_parts, is_data, member, option, some, wrapped};
use crate::pattern::replaced;
use crate::syntax::{Syntax, tagged};
use crate::view::shape::{THERE, is_there, spread::is_rows};

/// The rules `core` is, one for each of the facts it writes that are skipped
/// where another isn't: `(some ?x)` in one of several skips that fact alone. A
/// rule that marks none so is itself.
pub(crate) fn apart(core: Core) -> Vec<Core> {
    if core.kind.once() || core.assert.len() + core.retract.len() < 2 {
        return vec![core];
    }
    let of = |fact: &Member| {
        let mut needs = BTreeSet::new();
        if let Some((subject, _, value)) = fact_parts(&fact.form) {
            subject
                .iter()
                .for_each(|subject| needed(subject, &mut needs));
            needed(&value, &mut needs);
        }
        needs
    };
    let mut each: Vec<BTreeSet<String>> = Vec::new();
    for fact in core.assert.iter().chain(&core.retract) {
        let needs = of(fact);
        if !each.contains(&needs) {
            each.push(needs);
        }
    }
    if each.len() < 2 {
        return vec![core];
    }
    // What is written in every match first.
    each.sort_by_key(BTreeSet::len);
    each.into_iter()
        .map(|needs| {
            let mut rule = core.clone();
            rule.assert.retain(|fact| of(fact) == needs);
            rule.retract.retain(|fact| of(fact) == needs);
            rule
        })
        .collect()
}

/// The variables that `written`, a value a fact holds, marks `(some ?x)`
/// outside anything smaller that is skipped for it.
fn needed(written: &Syntax, into: &mut BTreeSet<String>) {
    match written {
        _ if is_data(written) || option(written).is_some() => {}
        _ if let Some(held) = some(written) => into.extend(plain(held).map(str::to_string)),
        _ if let Some(folded) = Folded::of(written) => {
            // A pick chooses the fact it stands in.
            if folded.how == How::Pick {
                needed(folded.of, into);
                folded.by.iter().for_each(|by| needed(by, into));
            }
        }
        Syntax::Map(entries) => entries.iter().for_each(|(_, value)| needed(value, into)),
        Syntax::Tuple(items) => items.iter().for_each(|item| needed(item, into)),
        Syntax::Application(_, operand) => {
            let parts = operand.items.iter().chain(operand.terms.values());
            parts.for_each(|part| needed(part, into));
        }
        _ => {}
    }
}

/// `written` with each `(some X)` in it written `X`.
pub(crate) fn bare(written: &Syntax) -> Syntax {
    match written {
        _ if is_data(written) => written.clone(),
        _ if let Some(held) = some(written) => bare(held),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (bare(key), bare(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(bare).collect()),
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            let parts = operand.items.iter_mut().chain(operand.terms.values_mut());
            parts.for_each(|part| *part = bare(part));
            Syntax::Application(Box::new(bare(operator)), operand)
        }
        _ => written.clone(),
    }
}

/// `core` with no `(some ?x)` in it, and no `(option ?x)` in what is made of
/// many rows, saying the same.
pub(crate) fn taken(core: &Core) -> Core {
    let mut core = core.clone();
    let mut left = Left::of(&core);
    let mut may = may_miss(&forms(&core.when));
    for premise in &mut core.when {
        // A record is built without a member that is missing, and two that
        // are missing are equal.
        if let Some((_, "=", _)) = formula_parts(&premise.form) {
            built(&premise.form, &mut left.there);
            left.there.extend(equated(&premise.form));
        }
        premise.form = bare(&sourced(&premise.form));
    }
    let deduces = core.kind == Kind::Deduce;
    let mut made = Vec::new();
    for fact in core.assert.iter_mut().chain(&mut core.retract) {
        let at = fact.at.clone();
        let value = |left: &mut Left, item: &Syntax| match deduces {
            true => left.value(item, At::Whole),
            false => left.written(item),
        };
        match &mut fact.form {
            // A command is its record alone.
            Syntax::Application(subject, operand) => {
                needed(subject, &mut left.there);
                *subject = Box::new(bare(subject));
                operand
                    .items
                    .iter_mut()
                    .chain(operand.terms.values_mut())
                    .for_each(|item| *item = value(&mut left, item));
            }
            other => *other = value(&mut left, other),
        }
        made.extend(left.made.drain(..).map(|form| Member {
            form,
            at: at.clone(),
            pair: None,
            made: true,
        }));
    }
    if !left.there.is_empty() {
        for premise in &mut core.when {
            premise.form = present_in(&premise.form, &left.there);
        }
    }
    may.retain(|name| !left.there.contains(name));
    let places = Places::of(&forms(&core.when));
    for premise in &mut core.unless {
        premise.form = excluded(&premise.form, &may, &places);
    }
    core.when.extend(made);
    core
}

fn forms(members: &[Member]) -> Vec<Syntax> {
    members.iter().map(|member| member.form.clone()).collect()
}

/// `premise`, one that must not hold, with no `(some ?x)` in it.
///
/// It doesn't hold where what it asks for is missing, but the engine takes two
/// that are both missing for equal. So an equality of two of `may` is asked as
/// one that is there and is the other, `({:source ?a :fallback ?a} coalesce
/// ?b)`: with no `?a` there is nothing to be `?b`. `places` puts the two in
/// one order, however the equality is written.
fn excluded(premise: &Syntax, may: &BTreeSet<String>, places: &Places) -> Syntax {
    let mut both = equated(premise);
    if both.len() != 2 || both.iter().any(|name| !may.contains(name)) || both[0] == both[1] {
        return bare(premise);
    }
    both.sort_by_cached_key(|name| places.of_variable(name));
    let [one, other] = [&both[0], &both[1]].map(|name| Syntax::Variable(name.clone()));
    let source = Syntax::Map(vec![
        (Syntax::Reference("source".into()), one.clone()),
        (Syntax::Reference("fallback".into()), one),
    ]);
    super::apply_parts(source, "coalesce", other)
}

/// The two variables of `premise`, an equality that [`excluded`] wrote.
fn excluded_equal(premise: &Premise) -> Option<(&Syntax, &Syntax)> {
    let Premise::Constraint { left, name, right } = premise else {
        return None;
    };
    let (Syntax::Map(entries), "coalesce") = (left, &**name) else {
        return None;
    };
    match entries.as_slice() {
        [(_, one @ Syntax::Variable(_)), (_, other)] if one == other => Some((one, right)),
        _ => None,
    }
}

/// The select `tree` with no `(some ?x)` in it, asking the same.
pub(crate) fn asked(tree: &Syntax) -> Syntax {
    let mut tree = tree.clone();
    let mut there = BTreeSet::new();
    let Syntax::Application(_, operand) = &mut tree else {
        return tree;
    };
    let written = operand.items.clone();
    let mut may = may_miss(&written);
    for premise in &mut operand.items {
        if let Some((_, "=", _)) = formula_parts(premise) {
            built(premise, &mut there);
            there.extend(equated(premise));
        }
        if premise.applies() != Some("unless") {
            *premise = bare(&sourced(premise));
        }
    }
    may.retain(|name| !there.contains(name));
    let places = Places::of(&written);
    for premise in &mut operand.items {
        if let Some(inner) = wrapped(premise, "unless") {
            *premise = apply("unless", vec![excluded(inner, &may, &places)]);
        } else if premise.applies() == Some("unless") {
            *premise = bare(premise);
        }
    }
    if !there.is_empty() {
        for premise in &mut operand.items {
            if premise.applies() != Some("unless") {
                *premise = present_in(premise, &there);
            }
        }
    }
    tree
}

/// `shown`, a stored rule, with the mark on each variable that may be missing
/// where a rule has to say what is done without it, as its author writes it.
/// `None` where nothing in it may be missing.
pub(crate) fn marked(shown: &Definition) -> Option<Definition> {
    let written = unmade(shown);
    let shown = written.as_ref().unwrap_or(shown);
    unmarked(shown).or(written)
}

/// `shown` without the premises made for its marks ([`taken`]), each written
/// in the place of the variable it is of. `None` where it has none.
fn unmade(shown: &Definition) -> Option<Definition> {
    // A value that may be missing is counted as the list of it.
    let one = |counted: &Syntax| match counted {
        Syntax::Tuple(items) => match items.as_slice() {
            [item] if option(item).is_some() => Some(item.clone()),
            _ => None,
        },
        _ => None,
    };
    let counted: Vec<&str> = (shown.assert.iter())
        .filter_map(|fact| plain(wrapped(&fact.is, "count")?))
        .collect();
    let mut made: BTreeMap<String, Syntax> = BTreeMap::new();
    let mut shown = shown.clone();
    shown.when.retain(|premise| {
        let Premise::Constraint {
            left: Syntax::Variable(name),
            name: word,
            right,
        } = premise
        else {
            return true;
        };
        let is = match (word == "=", right) {
            (false, _) => None,
            (true, Syntax::Variable(_)) if is_there(name) => Some(apply(SOME, vec![right.clone()])),
            (true, _) if is_there(name) => Some(one(right).unwrap_or(right.clone())),
            (true, _) if counted.contains(&&**name) => one(right),
            _ => None,
        };
        let kept = is.is_none();
        made.extend(is.map(|is| (name.clone(), is)));
        kept
    });
    if made.is_empty() {
        return None;
    }
    let first = made.clone();
    made.values_mut().for_each(|is| *is = replaced(is, &first));
    for fact in shown.assert.iter_mut().chain(&mut shown.retract) {
        fact.is = replaced(&fact.is, &made);
    }
    Some(shown)
}

/// `shown` with the mark on each variable that may be missing and stands
/// plainly where a rule has to say what is done without it.
fn unmarked(shown: &Definition) -> Option<Definition> {
    let mut may = BTreeSet::new();
    for premise in &shown.when {
        if let Premise::Fact(fact) = premise {
            optional_in(&fact.is, &mut may);
        }
    }
    for premise in &shown.when {
        // It keeps the rows with a value of the type alone.
        if let Premise::Type { of, .. } = premise {
            plain(of).map(|name| may.remove(name));
        }
    }
    if may.is_empty() {
        return None;
    }
    let mark = |word: &str, term: &mut Syntax| mark(term, word, &may);
    let mut shown = shown.clone();
    for premise in &mut shown.unless {
        if let Some((one, other)) = excluded_equal(premise) {
            *premise = Premise::Constraint {
                left: one.clone(),
                name: "=".into(),
                right: other.clone(),
            };
        }
    }
    for premise in shown.when.iter_mut().chain(&mut shown.unless) {
        match premise {
            Premise::Fact(fact) => {
                mark(SOME, &mut fact.of);
                mark(SOME, &mut fact.is);
            }
            Premise::Formula { input, output, .. } | Premise::Resolver { input, output, .. } => {
                mark(SOME, input);
                mark(SOME, output);
            }
            Premise::Constraint { left, name, right } => {
                let built = name == "=";
                if let ("coalesce", Syntax::Map(entries)) = (&**name, &mut *left) {
                    let source = entries
                        .iter_mut()
                        .find(|(key, _)| member(key) == Some("source"));
                    source
                        .into_iter()
                        .for_each(|(_, value)| mark("option", value));
                }
                for side in [left, right] {
                    match (built, &side) {
                        (true, Syntax::Map(_) | Syntax::Tuple(_)) => held(side, &may),
                        _ => mark(SOME, side),
                    }
                }
            }
            Premise::Type { .. } => {}
        }
    }
    for fact in shown.assert.iter_mut().chain(&mut shown.retract) {
        mark(SOME, &mut fact.of);
        held(&mut fact.is, &may);
    }
    Some(shown)
}

/// The variables `read` marks `(option ?x)`.
fn optional_in(read: &Syntax, into: &mut BTreeSet<String>) {
    match read {
        _ if is_data(read) => {}
        _ if let Some(held) = option(read) => into.extend(plain(held).map(str::to_string)),
        Syntax::Map(entries) => entries
            .iter()
            .for_each(|(_, value)| optional_in(value, into)),
        Syntax::Tuple(items) => items.iter().for_each(|item| optional_in(item, into)),
        Syntax::Application(_, operand) => {
            let parts = operand.items.iter().chain(operand.terms.values());
            parts.for_each(|part| optional_in(part, into));
        }
        _ => {}
    }
}

/// `term` with `word` on each plain variable of `may` in it.
fn mark(term: &mut Syntax, word: &str, may: &BTreeSet<String>) {
    if is_data(term) || option(term).is_some() || some(term).is_some() {
        return;
    }
    match term {
        Syntax::Variable(name) if may.contains(name) => {
            *term = apply(word, vec![term.clone()]);
        }
        Syntax::Map(entries) => entries.iter_mut().for_each(|(key, value)| {
            mark(key, word, may);
            mark(value, word, may);
        }),
        Syntax::Tuple(items) => items.iter_mut().for_each(|item| mark(item, word, may)),
        Syntax::Application(_, operand) => {
            let parts = operand.items.iter_mut().chain(operand.terms.values_mut());
            parts.for_each(|part| mark(part, word, may));
        }
        _ => {}
    }
}

/// `value`, which a rule makes, with the mark on each plain variable of `may`
/// in it: a record is made without the member, and anything else isn't made.
fn held(value: &mut Syntax, may: &BTreeSet<String>) {
    if is_data(value) {
        return;
    }
    match value {
        Syntax::Map(entries) => entries.iter_mut().for_each(|(_, value)| match value {
            Syntax::Variable(_) => mark(value, "option", may),
            value => held(value, may),
        }),
        Syntax::Tuple(items) => items.iter_mut().for_each(|item| held(item, may)),
        value => mark(value, SOME, may),
    }
}

/// `premise` with the source of a `coalesce`, which takes one that is
/// missing, written without its mark.
fn sourced(premise: &Syntax) -> Syntax {
    let mut premise = premise.clone();
    let taken = matches!(formula_parts(&premise), Some((_, "coalesce", _)));
    if let Syntax::Application(operator, operand) = &mut premise
        && taken
    {
        let input = match &mut **operator {
            Syntax::Map(entries) => entries,
            _ => match operand.items.first_mut() {
                Some(Syntax::Map(entries)) => entries,
                _ => return premise,
            },
        };
        for (key, value) in input {
            if member(key) == Some("source")
                && let Some(held) = option(value)
            {
                *value = held.clone();
            }
        }
    }
    premise
}

/// The variables that a record in `written`, one side of an equality, marks
/// `(some ?x)`.
fn built(written: &Syntax, there: &mut BTreeSet<String>) {
    match written {
        _ if is_data(written) => {}
        Syntax::Map(_) => needed(written, there),
        Syntax::Tuple(items) => items.iter().for_each(|item| built(item, there)),
        Syntax::Application(operator, operand) => {
            built(operator, there);
            operand.items.iter().for_each(|item| built(item, there));
        }
        _ => {}
    }
}

/// The variables that `premise`, an equality, says `(some ?x)` of as one of
/// its sides.
pub(super) fn equated(premise: &Syntax) -> Vec<String> {
    let Some((this, "=", is)) = formula_parts(premise) else {
        return Vec::new();
    };
    [this, is]
        .into_iter()
        .filter_map(|side| some(side).and_then(plain))
        .map(str::to_string)
        .collect()
}

/// Where in a fact a value stands.
#[derive(Clone, Copy, PartialEq, Eq)]
enum At {
    /// It is the whole of what the fact holds.
    Whole,
    /// It is a part of that.
    Part,
}

/// What taking the marks out of a rule leaves beside what it writes.
struct Left {
    /// The variables the rule has to have a value of.
    there: BTreeSet<String>,
    /// The premises made.
    made: Vec<Syntax>,
    /// Each variable a premise made says is there.
    named: BTreeSet<String>,
    /// How many patterns stand in a premise of their own.
    patterns: usize,
    /// Each name the rule has.
    names: Vec<String>,
    /// Whether the value is in a page.
    page: bool,
}

impl Left {
    fn of(core: &Core) -> Self {
        let mut names = Vec::new();
        let each = [&core.when, &core.unless, &core.assert, &core.retract];
        for member in each.into_iter().flatten() {
            member.form.variables(&mut names);
        }
        Self {
            there: BTreeSet::new(),
            made: Vec::new(),
            named: BTreeSet::new(),
            patterns: 0,
            names,
            page: false,
        }
    }

    /// The variable that is `pattern`, by a premise: where `apart`, one of
    /// what shows it alone, so that what the pattern lacks a value for is
    /// skipped there and nowhere else.
    fn lifted(&mut self, pattern: Syntax, apart: bool) -> Syntax {
        let name = loop {
            self.patterns += 1;
            let name = format!("each{}", self.patterns);
            if apart || !self.names.contains(&name) {
                break name;
            }
        };
        let is = Syntax::Variable(match apart {
            true => tagged(&name, THERE),
            false => name,
        });
        self.made.push(super::apply_parts(is.clone(), "=", pattern));
        is
    }

    /// The variable that is `name` where that has a value, and that no row
    /// without one has.
    fn some(&mut self, name: &str) -> Syntax {
        let there = Syntax::Variable(tagged(name, THERE));
        if self.named.insert(name.to_string()) {
            let first = Syntax::Variable(name.to_string());
            self.made
                .push(super::apply_parts(there.clone(), "=", first));
        }
        there
    }

    /// `written`, what a rule asserts, retracts or sends.
    fn written(&mut self, written: &Syntax) -> Syntax {
        needed(written, &mut self.there);
        bare(written)
    }

    /// `written`, a value a rule concludes, or a part of one that is in no row
    /// and nothing made of rows.
    fn value(&mut self, written: &Syntax, at: At) -> Syntax {
        match written {
            _ if is_data(written) => written.clone(),
            _ if let Some(held) = some(written) => {
                self.there.extend(plain(held).map(str::to_string));
                bare(held)
            }
            _ if let Some(held) = option(written) => match held {
                Syntax::Variable(_) => written.clone(),
                held => apply("option", vec![self.within(held)]),
            },
            _ if let Some(folded) = Folded::of(written) => match folded.how {
                How::Gather => self.gathered(&folded, at),
                How::Pick => {
                    folded.by.iter().for_each(|by| needed(by, &mut self.there));
                    needed(folded.of, &mut self.there);
                    folded.with(&|part| bare(part))
                }
                How::Row => self.rows(&folded),
            },
            Syntax::Tuple(_) if at == At::Whole && !self.page => self.list(written),
            _ => self.parts(written, &mut |left, part| left.value(part, At::Part)),
        }
    }

    /// `written`, a list that is the whole value or a part of such a one. There
    /// is none where a part of it is missing, so that says by itself what
    /// `(some ?x)` says.
    fn list(&mut self, written: &Syntax) -> Syntax {
        self.parts(written, &mut |left, part| match part {
            _ if let Some(held) = some(part) => bare(held),
            Syntax::Tuple(_) => left.list(part),
            _ => left.value(part, At::Part),
        })
    }

    /// `written` with each part of it as `each` gives it.
    fn parts(
        &mut self,
        written: &Syntax,
        each: &mut dyn FnMut(&mut Self, &Syntax) -> Syntax,
    ) -> Syntax {
        match written {
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| {
                        let page = self.page;
                        self.page |= member(key) == Some(PAGE);
                        let value = each(self, value);
                        self.page = page;
                        (key.clone(), value)
                    })
                    .collect(),
            ),
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(|item| each(self, item)).collect())
            }
            Syntax::Application(operator, operand) => {
                let mut operand = operand.clone();
                let parts = operand.items.iter_mut().chain(operand.terms.values_mut());
                parts.for_each(|part| *part = each(self, part));
                Syntax::Application(operator.clone(), operand)
            }
            _ => written.clone(),
        }
    }

    /// `held`, what an `(option FORM)` leaves out where a plain variable in it
    /// is missing: `(some ?x)` in it says the same.
    fn within(&mut self, held: &Syntax) -> Syntax {
        match held {
            _ if let Some(held) = some(held) => bare(held),
            _ if Folded::of(held).is_some() || option(held).is_some() => self.value(held, At::Part),
            _ if is_data(held) => held.clone(),
            _ => self.parts(held, &mut |left, part| left.within(part)),
        }
    }

    /// `folded`, a `count` or a `distinct`, over one variable where it stands
    /// in more: what it is of is that by a premise.
    fn gathered(&mut self, folded: &Folded<'_>, at: At) -> Syntax {
        let counts = folded.counts();
        let of = match folded.of {
            of if let Some(held) = some(of) => bare(held),
            // A missing value counts as one: `[]` is no other value.
            of if let Some(held) = option(of).filter(|held| plain(held).is_some()) => {
                match counts {
                    true => {
                        let one = Syntax::Tuple(vec![of.clone()]);
                        self.lifted(one, at == At::Part)
                    }
                    false => held.clone(),
                }
            }
            of @ (Syntax::Map(_) | Syntax::Tuple(_)) => {
                let mut skips = BTreeSet::new();
                needed(of, &mut skips);
                let pattern = self.row(of);
                match skips.is_empty() && at == At::Whole {
                    true => pattern,
                    false => self.lifted(pattern, true),
                }
            }
            of => of.clone(),
        };
        folded.with(&|_| of.clone())
    }

    /// `folded`, rows after the dots, each row without its marks.
    fn rows(&mut self, folded: &Folded<'_>) -> Syntax {
        let of = match folded.of {
            of if let Some(held) = some(of) => bare(held),
            of if let Some(held) = option(of) => match plain(held) {
                Some(_) => held.clone(),
                None => apply("option", vec![self.within(held)]),
            },
            of => self.row(of),
        };
        let by = folded.by.map(|by| match some(by).and_then(plain) {
            Some(name) => {
                let name = name.to_string();
                self.some(&name)
            }
            None => by.clone(),
        });
        folded.with_each(of, by)
    }

    /// `row`, a list, a record or an element that is skipped whole where one
    /// it marks `(some ?x)` is missing.
    fn row(&mut self, row: &Syntax) -> Syntax {
        // A list has no row without a part, and says so by itself.
        let list = matches!(row, Syntax::Tuple(_)) && !self.page;
        self.parts(row, &mut |left, part| match some(part) {
            Some(held) if list => bare(held),
            _ => left.in_row(part),
        })
    }

    /// `part`, somewhere in a row.
    fn in_row(&mut self, part: &Syntax) -> Syntax {
        match part {
            _ if is_data(part) => part.clone(),
            _ if let Some(held) = some(part) => match plain(held) {
                Some(name) => {
                    let name = name.to_string();
                    self.some(&name)
                }
                None => bare(held),
            },
            _ if Folded::of(part).is_some() || option(part).is_some() || is_rows(part) => {
                self.value(part, At::Part)
            }
            _ => self.parts(part, &mut |left, part| left.in_row(part)),
        }
    }
}
