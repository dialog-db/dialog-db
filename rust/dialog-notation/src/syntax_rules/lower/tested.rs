//! What a rule about syntax asks of one part of a form beside its
//! pattern: `(keyword ?k)`, `(integer ?n)`, `(list ?x)`, and how it
//! compares with what the rule writes out, `(?x = 1)`, `(?x > 1)`, each
//! alone or under `unless`.
//!
//! What a variable of a pattern holds is syntax, a tree, and not the
//! value a constant of the tree writes, so a type test read as any other
//! rule reads one holds of no part at all. The driver has the form, so
//! it says of each part of it which of the tests the rules ask hold,
//! and a test is a read of that: `(?form :syntax-form/is-keyword* ?k)`.
//! Both ways of evaluating the rules read the same facts.
//!
//! A variable tested is a part a pattern of the rule took, a member of a
//! run it took, a part a premise takes apart from one of those, or another
//! name for one, `(?z = ?x)`. A test of any other variable is refused: what
//! it holds came through a relation a rule concludes, as a tree, and a test
//! of the tree's value would hold of none.

use std::borrow::Cow;

use super::*;
use dialog_query::Term;
use dialog_query::constraint::{AtLeast, AtMost, Equality, GreaterThan, LessThan};
use dialog_query::types::Any;

use super::super::fit;
use crate::phase::expand::{SHAPES, is_shaped};
use crate::primitive::QUOTE;

/// What the relation of a test is called before the test's word.
const IS: &str = "syntax-form/is-";

/// The relation the parts of a form that are what `kind` says are kept
/// under.
fn relation(kind: &str) -> String {
    format!("{IS}{kind}*")
}

/// Whether `relation` is one a test is read by ([`relation`]).
pub(super) fn is_test(relation: &str) -> bool {
    relation.starts_with(IS)
}

/// The attribute the parts of a form that are what `kind` says are kept
/// under.
pub(in crate::syntax_rules) fn attribute(kind: &str) -> String {
    format!("syntax.form/is-{kind}")
}

/// The claim of the relation [`attribute`] is of.
pub(in crate::syntax_rules) fn claim(kind: &str) -> String {
    format!(
        "(concept :{} :the {} :as any)",
        relation(kind).trim_end_matches('*'),
        attribute(kind)
    )
}

/// What a rule asks of one part of a form.
#[derive(Clone, Debug)]
pub enum Test {
    /// What kind of node it is, or of what type it is a constant.
    Is(String),
    /// How it compares with what the rule writes out, `(?x = 1)` or
    /// `(?x > 1)`.
    Against(Compared, Syntax),
}

/// How a part is compared with what a rule writes out.
#[derive(Clone, Copy, Debug)]
pub enum Compared {
    Equal,
    Less,
    AtMost,
    Greater,
    AtLeast,
}

impl Compared {
    /// The comparison `name` writes, of the part on its left, or on its
    /// right where the rule writes the constant first.
    fn of(name: &str, constant_first: bool) -> Option<Compared> {
        Some(match (name, constant_first) {
            ("=", _) => Compared::Equal,
            ("<", false) | (">", true) => Compared::Less,
            ("<=", false) | (">=", true) => Compared::AtMost,
            (">", false) | ("<", true) => Compared::Greater,
            (">=", false) | ("<=", true) => Compared::AtLeast,
            _ => return None,
        })
    }

    /// Whether `part` compares so with `with`: trees where equality is
    /// asked, and the values two constants write where an order is.
    fn holds(self, part: &Syntax, with: &Syntax) -> bool {
        let (Syntax::Constant(one), Syntax::Constant(other)) = (part, with) else {
            return matches!(self, Compared::Equal) && fit::alike(part, with);
        };
        // A constant is a literal, as in any rule that writes it.
        let literal = Term::<Any>::Constant(other.clone());
        let of = Term::<Any>::blank();
        match self {
            Compared::Equal => Equality::holds(one, other),
            Compared::Less => LessThan::new(of, literal).holds_of(one, other),
            Compared::AtMost => AtMost::new(of, literal).holds_of(one, other),
            Compared::Greater => GreaterThan::new(of, literal).holds_of(one, other),
            Compared::AtLeast => AtLeast::new(of, literal).holds_of(one, other),
        }
    }
}

impl Test {
    /// What its relation is called after [`IS`]: one name for one test.
    fn named(&self) -> String {
        match self {
            Test::Is(kind) => kind.clone(),
            Test::Against(how, with) => named_by('c', format!("{how:?} {with}")),
        }
    }

    /// Whether it holds of `part`.
    pub(in crate::syntax_rules) fn holds(&self, part: &Syntax) -> bool {
        match self {
            Test::Is(kind) => holds(kind, part),
            Test::Against(how, with) => how.holds(part, with),
        }
    }
}

/// Whether `part` is what `kind` says: one of the kinds of node
/// ([`SHAPES`]), or a type, of which the part is a constant: one
/// that can be written where the type is declared, so `4` is an `integer`
/// and a `float`, and `4.5` is no `integer`.
fn holds(kind: &str, part: &Syntax) -> bool {
    if SHAPES.contains(&kind) {
        return is_shaped(kind, part);
    }
    let Syntax::Constant(value) = part else {
        return false;
    };
    serde_json::from_value::<dialog_query::types::Type>(serde_json::Value::String(
        crate::primitive::type_uri(kind),
    ))
    .is_ok_and(|kind| kind.holds(value))
}

/// Every part of `node`, itself first: what a variable of a pattern can
/// take of it. A key is a part as the keyword it is written as.
pub(in crate::syntax_rules) fn parts<'a>(node: &'a Syntax, found: &mut Vec<Cow<'a, Syntax>>) {
    found.push(Cow::Borrowed(node));
    let keyed = |entries: &'a [(Syntax, Syntax)], found: &mut Vec<Cow<'a, Syntax>>| {
        for (key, value) in entries {
            match key {
                Syntax::Reference(name) if name.is_empty() => {}
                Syntax::Reference(name) if !phase::is_type_word(name) => {
                    found.push(Cow::Owned(phase::keyword(name)));
                }
                key => parts(key, found),
            }
            parts(value, found);
        }
    };
    match node {
        Syntax::Application(operator, operand) => {
            parts(operator, found);
            operand.items.iter().for_each(|item| parts(item, found));
            for (name, value) in &operand.terms {
                found.push(Cow::Owned(phase::keyword(name)));
                parts(value, found);
            }
        }
        Syntax::Map(entries) => keyed(entries, found),
        Syntax::Tuple(items) => items.iter().for_each(|item| parts(item, found)),
        Syntax::Said(form, said) => {
            parts(form, found);
            for said in said {
                said.values.iter().for_each(|value| parts(value, found));
            }
        }
        Syntax::Variable(_) | Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// The word and the variable of a test, `(keyword ?k)`.
fn test(premise: &Syntax) -> Option<(&str, &str)> {
    let kind = premise.applies()?;
    let operand = premise.operand()?;
    let [Syntax::Variable(name)] = operand.items.as_slice() else {
        return None;
    };
    let known = SHAPES.contains(&kind) || (kind != "any" && phase::written_type(premise).is_some());
    (known && operand.terms.is_empty()).then_some((kind, name))
}

/// The word of a test that names no part, `(keyword _)`.
fn blank_test(premise: &Syntax) -> Option<&str> {
    let kind = premise.applies()?;
    let operand = premise.operand()?;
    let asks = SHAPES.contains(&kind) || phase::written_type(premise).is_some();
    (asks && operand.terms.is_empty() && matches!(operand.items.as_slice(), [Syntax::Blank]))
        .then_some(kind)
}

/// The variables of `node`, and of those the ones that take several
/// parts: what stands after `...`, and every variable of a pattern
/// written there.
fn taken(node: &Syntax, several: bool, found: &mut BTreeMap<String, bool>) {
    if let Some(run) = rest_of(node) {
        return taken(run, true, found);
    }
    match node {
        Syntax::Variable(name) => *found.entry(name.clone()).or_default() |= several,
        Syntax::Application(operator, operand) => {
            taken(operator, several, found);
            for item in operand.items.iter().chain(operand.terms.values()) {
                taken(item, several, found);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                let rest = matches!(key, Syntax::Reference(name) if name == REST);
                taken(key, several, found);
                taken(value, several || rest, found);
            }
        }
        Syntax::Tuple(items) => items.iter().for_each(|item| taken(item, several, found)),
        Syntax::Said(form, said) => {
            taken(form, several, found);
            for said in said {
                said.values
                    .iter()
                    .for_each(|value| taken(value, several, found));
            }
        }
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// The parts the variables of a rule hold.
struct Parts {
    /// The form each variable is a part of, and whether it takes several.
    held: BTreeMap<String, (Syntax, bool)>,
    /// The variables that hold a tree another rule passed on, by a
    /// relation of the author's own.
    passed: BTreeSet<String>,
}

impl Parts {
    /// Those of `rule`, where `passes` says of a relation whether a rule
    /// concludes trees by it.
    fn of(rule: &Core, passes: &dyn Fn(&str) -> bool) -> Parts {
        let mut held_by: BTreeMap<String, (Syntax, bool)> = BTreeMap::new();
        let mut passed = BTreeSet::new();
        for member in &rule.when {
            if let Some((subject, value)) = form_premise(&member.form) {
                if let Some(pattern) = held(value) {
                    let mut found = BTreeMap::new();
                    taken(pattern, false, &mut found);
                    for (name, several) in found {
                        held_by.entry(name).or_insert((subject.clone(), several));
                    }
                }
            } else if let Some((_, relation, Syntax::Variable(name))) =
                phase::fact_parts(&member.form)
                && relation.as_label().is_some_and(passes)
            {
                passed.insert(name.clone());
            }
        }
        // What the other premises name of those parts, each found once
        // what it is found by is.
        loop {
            let before = (held_by.len(), passed.len());
            for member in &rule.when {
                // A part of a part, ``(?effect = `(assert ?fact))``.
                if let Some((name, pattern)) = taken_apart(&member.form) {
                    let mut found = BTreeMap::new();
                    taken(pattern, false, &mut found);
                    if let Some((subject, false)) = held_by.get(name).cloned() {
                        for (name, several) in found {
                            held_by.entry(name).or_insert((subject.clone(), several));
                        }
                    } else if passed.contains(name) {
                        passed.extend(found.into_keys());
                    }
                    continue;
                }
                let Some((Syntax::Variable(input), formula, Syntax::Variable(output))) =
                    phase::formula_parts(&member.form)
                else {
                    continue;
                };
                if formula != "=" && formula != MEMBER {
                    continue;
                }
                match (formula, held_by.get(input), held_by.get(output)) {
                    // A member of a run is one part.
                    (MEMBER, Some((subject, true)), None) => {
                        let subject = subject.clone();
                        held_by.insert(output.clone(), (subject, false));
                    }
                    // Another name for a part.
                    ("=", Some(part), None) => {
                        let part = part.clone();
                        held_by.insert(output.clone(), part);
                    }
                    ("=", None, Some(part)) => {
                        let part = part.clone();
                        held_by.insert(input.clone(), part);
                    }
                    _ => {}
                }
                if passed.contains(input) {
                    passed.insert(output.clone());
                } else if formula == "=" && passed.contains(output) {
                    passed.insert(input.clone());
                }
            }
            if (held_by.len(), passed.len()) == before {
                break;
            }
        }
        passed.retain(|name| !held_by.contains_key(name));
        Parts {
            held: held_by,
            passed,
        }
    }

    /// Whether `name` holds a tree and no value a formula takes.
    fn holds(&self, name: &str) -> bool {
        self.held.contains_key(name) || self.passed.contains(name)
    }
}

/// The relations of their authors' own by which `rules` conclude trees: a
/// template, a form after a quote, a part a pattern took, or what such a
/// relation passed on.
pub(super) fn passed_on(rules: &[Read], kept: &Kept) -> BTreeSet<String> {
    let mut passed: BTreeSet<String> = BTreeSet::new();
    loop {
        let before = passed.len();
        for rule in rules {
            let parts = Parts::of(&rule.core, &|relation| {
                kept.attributes(relation)
                    .into_iter()
                    .any(|the| passed.contains(the))
            });
            for member in &rule.core.assert {
                let Some((_, relation, value)) = phase::fact_parts(&member.form) else {
                    continue;
                };
                // A record or a list of values, some of them parts, is a
                // value: its members are read as any other's.
                let tree = held(&value).is_some()
                    || after_quote(&value).is_some()
                    || matches!(&value, Syntax::Variable(name) if parts.holds(name));
                if let Some(relation) = relation.as_label()
                    && tree
                {
                    passed.extend(kept.attributes(relation).into_iter().map(str::to_string));
                }
            }
        }
        if passed.len() == before {
            return passed;
        }
    }
}

/// What a premise writes out in full, no variable or blank of it: a
/// constant, a list or a map of constants, or what stands after a
/// backtick or a quote.
fn written_out(node: &Syntax) -> Option<&Syntax> {
    fn whole(node: &Syntax) -> bool {
        match node {
            Syntax::Variable(_) | Syntax::Blank => false,
            Syntax::Constant(_) | Syntax::Reference(_) => true,
            Syntax::Tuple(items) => items.iter().all(whole),
            Syntax::Map(entries) => entries
                .iter()
                .all(|(key, value)| whole(key) && whole(value)),
            Syntax::Application(operator, operand) => {
                whole(operator)
                    && operand.items.iter().all(whole)
                    && operand.terms.values().all(whole)
            }
            Syntax::Said(..) => false,
        }
    }
    if let Some(quoted) = after_quote(node) {
        return Some(quoted);
    }
    let node = held(node).unwrap_or(node);
    whole(node).then_some(node)
}

/// The form after the quote `node` is, `'(foo 1)`: data, whatever is in
/// it.
fn after_quote(node: &Syntax) -> Option<&Syntax> {
    match node.operand()?.items.as_slice() {
        [form] if node.applies() == Some(QUOTE) => Some(form),
        _ => None,
    }
}

/// What the premises of `rule` that must hold say a variable is, written
/// out in full: `1` of `?z` by `(?z = 1)`, and of `?y` by `(?y = ?z)`
/// beside it. A variable that is a part is read of its form instead.
fn constants<'a>(rule: &'a Core, parts: &Parts) -> BTreeMap<&'a str, &'a Syntax> {
    let mut found: BTreeMap<&str, &Syntax> = BTreeMap::new();
    loop {
        let before = found.len();
        for member in &rule.when {
            let Some((input, "=", output)) = phase::formula_parts(&member.form) else {
                continue;
            };
            for (one, other) in [(input, output), (output, input)] {
                let Syntax::Variable(name) = one else {
                    continue;
                };
                let written = match other {
                    Syntax::Variable(other) => found.get(other.as_str()).copied(),
                    other => written_out(other).map(|_| other),
                };
                if let Some(written) = written
                    && !parts.holds(name)
                {
                    found.entry(name).or_insert(written);
                }
            }
        }
        if found.len() == before {
            return found;
        }
    }
}

/// The relation `premise` reads and what it asks of the value there, where a
/// rule passes trees on by that relation and this is asked of a value: a value
/// written out, `1`, a type, `(integer ?n)`, or a list, a set or a record of
/// values, `[?one ... _]`.
fn value_passed(premise: &Syntax, survey: &Survey) -> Option<(Syntax, Syntax)> {
    if form_premise(premise).is_some() {
        return None;
    }
    let (_, relation, value) = phase::fact_parts(premise)?;
    let asked = test(&value).is_some()
        || blank_test(&value).is_some_and(|kind| kind != "any")
        || (held(&value).is_none()
            && after_quote(&value).is_none()
            && (written_out(&value).is_some()
                || matches!(value, Syntax::Tuple(_) | Syntax::Map(_))));
    (asked && survey.passes(relation.as_label()?)).then(|| (relation.clone(), value))
}

/// The refusal of a premise that asks of a tree what is asked of a value.
fn no_value(premise: &Syntax, name: &str, why: &str) -> Error {
    Error::Refused(format!(
        "{premise}: ?{name} holds a part of a form as it is written, {why}"
    ))
}

/// `rule` with each test of a part read as a fact of its form, and the
/// tests, by the names of their relations.
pub(super) fn tested(
    rule: &Core,
    survey: &Survey,
) -> Result<(Core, BTreeMap<String, Test>), Error> {
    let mut tests = BTreeMap::new();
    let asks = |member: &phase::Member| {
        value_passed(&member.form, survey).is_some()
            || test(&member.form).is_some()
            || blank_test(&member.form).is_some()
            || phase::formula_parts(&member.form).is_some()
    };
    if !rule
        .when
        .iter()
        .chain(rule.unless.iter().flatten())
        .any(asks)
    {
        return Ok((rule.clone(), tests));
    }
    let parts = Parts::of(rule, &|relation| survey.passes(relation));
    let constants = constants(rule, &parts);
    // What a formula gives or takes is a value, and equal to no part.
    let mut computed: Vec<String> = Vec::new();
    for member in &rule.when {
        if let Some((_, formula, _)) = phase::formula_parts(&member.form)
            && formula != "="
            && !formula.starts_with("collection-")
        {
            member.form.mentioned(&mut computed);
        }
    }
    // By another name too, `(?y = ?z)`.
    loop {
        let before = computed.len();
        for member in &rule.when {
            if let Some((Syntax::Variable(one), "=", Syntax::Variable(other))) =
                phase::formula_parts(&member.form)
            {
                match (computed.contains(one), computed.contains(other)) {
                    (true, false) => computed.push(other.clone()),
                    (false, true) => computed.push(one.clone()),
                    _ => {}
                }
            }
        }
        if computed.len() == before {
            break;
        }
    }
    // What a side of a premise says, a variable by what it is said to be.
    let said = |side: &Syntax| -> Syntax {
        let known = match side {
            Syntax::Variable(name) => constants.get(name.as_str()).copied(),
            _ => None,
        };
        known.unwrap_or(side).clone()
    };
    // The part `name` holds, where a test of it can be read as a fact.
    let one = |premise: &Syntax, name: &str| -> Result<Syntax, Error> {
        match parts.held.get(name) {
            None => Err(Error::Refused(format!(
                "{premise}: ?{name} is no part that a pattern of this rule takes, so nothing \
                 says what it was written as: test it in the rule that takes it from the form"
            ))),
            Some((_, true)) => Err(Error::Refused(format!(
                "{premise}: ?{name} takes several parts, and a test is of one: name one of \
                 them, `(?{name} {MEMBER} ?one)`, and test that"
            ))),
            Some((subject, false)) => Ok(subject.clone()),
        }
    };
    let mut asked = |subject: &Syntax, name: &str, test: Test| {
        let named = test.named();
        let read = fact(
            subject,
            &relation(&named),
            Syntax::Variable(name.to_string()),
        );
        tests.insert(named, test);
        read
    };
    let mut taken_names: Vec<String> = Vec::new();
    for member in rule
        .when
        .iter()
        .chain(rule.unless.iter().flatten())
        .chain(&rule.assert)
    {
        member.form.mentioned(&mut taken_names);
    }
    // What `premise` is read as; `denied`, that it stands under `unless`.
    let mut read = |premise: &Syntax, denied: bool| -> Result<Vec<Syntax>, Error> {
        if let Some((relation, value)) = value_passed(premise, survey) {
            return Err(Error::Refused(format!(
                "{premise}: a rule passes a part of a form on by {relation}, as it is written, \
                 and {value} is of a value, which it never equals: test the part in the rule \
                 that takes it from the form, or name it and compare it with what stands \
                 after a backtick, `(?part = `[1 2])`"
            )));
        }
        if let Some((kind, name)) = test(premise) {
            let subject = one(premise, name)?;
            return Ok(vec![asked(&subject, name, Test::Is(kind.to_string()))]);
        }
        if let Some(kind) = blank_test(premise) {
            return Err(Error::Refused(format!(
                "{premise}: _ names no part of the form, so nothing says what is asked to be \
                 {kind}: name the part in the pattern, and test that"
            )));
        }
        let same = || Ok(vec![premise.clone()]);
        let Some((input, formula, output)) = phase::formula_parts(premise) else {
            return same();
        };
        // `_` is equal to anything, and nothing says what it is to be less
        // or more.
        let blanks = [input, output].map(|side| matches!(side, Syntax::Blank));
        let asks_nothing = match Compared::of(formula, false) {
            Some(Compared::Equal) => blanks == [true, true],
            Some(_) => blanks.contains(&true),
            None => false,
        };
        if asks_nothing {
            return Err(Error::Refused(format!(
                "{premise}: _ names no part of the form, so there is nothing to compare: name \
                 the part in the pattern, and compare that"
            )));
        }
        // The part a side of the premise is, a variable alone.
        let part = |side: &Syntax| match side {
            Syntax::Variable(name) if parts.holds(name) => Some(name.clone()),
            _ => None,
        };
        let run = |name: &str| matches!(parts.held.get(name), Some((_, true)));
        if formula == MEMBER {
            let Some(name) = part(input) else {
                return same();
            };
            if !run(&name) && parts.held.contains_key(&name) {
                return Err(no_value(
                    premise,
                    &name,
                    "one part, and no run of them: take its members by a pattern, \
                     `[... ?members]`",
                ));
            }
            let output = &said(output);
            let Some(with) = written_out(output) else {
                return match output {
                    Syntax::Variable(_) | Syntax::Blank => same(),
                    output if held(output).is_some() => same(),
                    _ => Err(no_value(
                        premise,
                        &name,
                        "and a pattern of it is written after a backtick",
                    )),
                };
            };
            if denied || !parts.held.contains_key(&name) {
                return Err(unsupported(format!(
                    "{premise}: whether a run holds what is written out, under `unless` or of \
                     what another rule passed on (say it in a rule of its own, by a relation \
                     of the form, and deny that)"
                )));
            }
            let mut at = 1;
            let member = loop {
                let name = format!("member{at}");
                if !taken_names.contains(&name) {
                    break name;
                }
                at += 1;
            };
            taken_names.push(member.clone());
            let subject = parts.held[&name].0.clone();
            return Ok(vec![
                phase::apply_parts(input.clone(), MEMBER, Syntax::Variable(member.clone())),
                asked(
                    &subject,
                    &member,
                    Test::Against(Compared::Equal, with.clone()),
                ),
            ]);
        }
        let sides = match (part(input), part(output)) {
            (Some(name), None) => Some((name, output, false)),
            (None, Some(name)) => Some((name, input, true)),
            (Some(_), Some(_)) if formula == "=" => return same(),
            (Some(name), Some(_)) => Some((name, output, false)),
            (None, None) => None,
        };
        let Some((name, other, constant_first)) = sides else {
            // A part inside a record a formula takes, or in what it gives.
            let mut named = Vec::new();
            premise.mentioned(&mut named);
            return match named.iter().find(|name| parts.holds(name)) {
                Some(name) if formula != "=" => Err(no_value(
                    premise,
                    name,
                    "and a formula is of the value it writes, which it does not read",
                )),
                _ => same(),
            };
        };
        let other = &said(other);
        let how = Compared::of(formula, constant_first);
        if matches!(how, Some(Compared::Equal)) {
            // A run is empty by its value, which a stored rule writes
            // after a backtick.
            let empty = written_out(other)
                .filter(|written| matches!(written, Syntax::Tuple(items) if items.is_empty()));
            if let Some(empty) = empty
                && run(&name)
            {
                let run = Syntax::Variable(name);
                return Ok(vec![phase::apply_parts(run, "=", empty.clone())]);
            }
            // Anything is a blank, and a part another rule passed on is a
            // tree, as what is quoted is.
            let tree = held(other).or_else(|| after_quote(other)).is_some();
            if matches!(other, Syntax::Blank) || (parts.passed.contains(&name) && tree) {
                return same();
            }
        }
        match (how, written_out(other)) {
            (Some(how), Some(with)) => {
                let subject = one(premise, &name)?;
                Ok(vec![asked(
                    &subject,
                    &name,
                    Test::Against(how, with.clone()),
                )])
            }
            (Some(Compared::Equal), None)
                if matches!(other, Syntax::Variable(other)
                    if !parts.holds(other) && computed.contains(other)) =>
            {
                Err(no_value(
                    premise,
                    &name,
                    "and what a formula gives is a value, which it never equals",
                ))
            }
            // Joined with a value of the rule's, or taken apart after a
            // backtick.
            (Some(Compared::Equal), None)
                if run(&name) || matches!(other, Syntax::Variable(_)) || held(other).is_some() =>
            {
                same()
            }
            (Some(Compared::Equal), None) => Err(no_value(
                premise,
                &name,
                "and a pattern of it is written after a backtick",
            )),
            // A run is a list, whatever its members are.
            _ if run(&name) && formula.starts_with("collection-") => same(),
            _ => Err(no_value(
                premise,
                &name,
                "and a formula is of the value it writes, which it does not read",
            )),
        }
    };
    let mut lowered = rule.clone();
    let mut each = |members: &[phase::Member], denied: bool| -> Result<Vec<phase::Member>, Error> {
        let mut made = Vec::with_capacity(members.len());
        for member in members {
            for form in read(&member.form, denied)? {
                let mut member = member.clone();
                member.form = form;
                made.push(member);
            }
        }
        Ok(made)
    };
    lowered.when = each(&rule.when, false)?;
    lowered.unless = rule
        .unless
        .iter()
        .map(|fact| each(fact, true))
        .collect::<Result<_, _>>()?;
    Ok((lowered, tests))
}
