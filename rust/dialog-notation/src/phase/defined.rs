//! A primitive form as the [`Definition`] Dialog-DB has of a rule
//! ([`dialog_query::definition`]), made of what the author wrote once every
//! name in it is resolved, and of nothing the compile makes of it.
//!
//! The two are one grammar, spelled differently:
//!
//! | here | a definition |
//! |---|---|
//! | `claim-one`, `math-sum`, `=` | `dialog/claim-one`, `dialog/math-sum`, `dialog/=` |
//! | a write of a `deduce` in `:memory` | in `_` |
//! | a write of an `induce` in `_` | in `:memory` |
//! | `` `(app/do (text ?t)) `` | the list, and `(text ?t)` beside it |
//! | `(keyword ?k)` | `(entity ?k)` |
//! | `(any ?x)` | `?x` |
//! | a fact read by `{:a ?x}` | by `{:a ?x ... _}` |
//!
//! What is said of a rule and is no part of it, its `:name` and its
//! `:description`, is left out.

use std::collections::BTreeSet;

use dialog_corpus::{Composite, Value};
use dialog_query::definition::Definition;
use dialog_query::formula::name::{full_of, short};

use crate::Error;
use crate::compile::says_more;
use crate::data;
use crate::pattern::{REST, rest_of};
use crate::primitive::{Keyed, LIST, QUASIQUOTE, QUOTE, TYPED};
use crate::syntax::{Parameters, Syntax};

use super::arguments;
use super::core::Kind;
use super::keyword;
use super::primitive::{self, Fact, Premise, The};

/// The definition `rule` is.
pub fn defined(rule: &primitive::Definition) -> Result<Definition, Error> {
    let deduces = rule.kind == Kind::Deduce;
    let mut named = Vec::new();
    rule.form().variables(&mut named);
    let mut made = Making {
        beside: Vec::new(),
        taken: named.into_iter().collect(),
    };
    let mut when = made.members(&rule.when, &rule.unless)?;
    let mut writes = |facts: &[Fact]| -> Result<Option<Value>, Error> {
        if facts.is_empty() {
            return Ok(None);
        }
        let writes = facts.iter().map(|fact| made.write(fact, deduces));
        set(writes.collect::<Result<Vec<_>, _>>()?).map(Some)
    };
    let assert = writes(&rule.assert)?;
    let retract = writes(&rule.retract)?;
    when.append(&mut made.beside);
    let mut body = vec![("when", set(when)?)];
    body.extend(assert.map(|assert| ("assert", assert)));
    body.extend(retract.map(|retract| ("retract", retract)));
    if let Some(on) = rule.key("on") {
        body.push(("on", trigger(on)?));
    }
    let opens = word(if deduces { "deduce" } else { "induce" })?;
    let value = list([opens, record(body)?])?;
    Definition::read(&value).map_err(|error| Error::Refused(error.to_string()))
}

/// A gather as a premise of a definition: a query of its own, `when` and the
/// gathers `within` it, which gives `gives` the `word` of `is` over what it
/// answers for each value of `of`.
pub(crate) struct Gathering<'a> {
    pub word: &'a str,
    pub is: &'a Syntax,
    pub of: &'a [String],
    pub by: &'a [String],
    pub when: &'a [Syntax],
    pub within: Vec<Value>,
    pub gives: &'a Syntax,
}

impl Gathering<'_> {
    /// The premise, each variable made for it one that is not `taken`.
    pub(crate) fn defined(self, taken: &mut BTreeSet<String>) -> Result<Value, Error> {
        let mut made = Making {
            beside: Vec::new(),
            taken: std::mem::take(taken),
        };
        let (when, unless) = super::read_back::premises(self.when)?;
        let mut when = made.members(&when, &unless)?;
        let is = made.shape(&super::handler::encoded(self.is)?)?;
        when.append(&mut made.beside);
        when.extend(self.within);
        let gives = made.shape(self.gives)?;
        *taken = made.taken;
        let named = |names: &[String]| {
            data::tuple(
                names
                    .iter()
                    .map(|name| variable(name))
                    .collect::<Result<Vec<_>, _>>()?,
            )
        };
        let mut body = vec![("of", is), ("per", named(self.of)?), ("when", set(when)?)];
        if matches!(self.word, LIST | "first") {
            body.push(("order", named(self.by)?));
        }
        list([record(body)?, data::symbol(&full_of(self.word))?, gives])
    }
}

/// The deduction of `heads` from `when` and the gathers `within`.
pub(crate) fn gathering(
    when: &[Syntax],
    within: Vec<Value>,
    heads: &[Fact],
    taken: BTreeSet<String>,
) -> Result<Definition, Error> {
    let mut made = Making {
        beside: Vec::new(),
        taken,
    };
    let (when, unless) = super::read_back::premises(when)?;
    let mut when = made.members(&when, &unless)?;
    let writes = heads.iter().map(|head| made.write(head, true));
    let assert = set(writes.collect::<Result<_, _>>()?)?;
    when.append(&mut made.beside);
    when.extend(within);
    let value = list([
        word("deduce")?,
        record(vec![("when", set(when)?), ("assert", assert)])?,
    ])?;
    Definition::read(&value).map_err(|error| Error::Refused(error.to_string()))
}

/// What fires the rule: one relation as it is, several as a set.
fn trigger(on: &Syntax) -> Result<Value, Error> {
    let constant = |on: &Syntax| match on {
        Syntax::Constant(value) => Ok(value.clone()),
        other => Err(Error::Unnamed("on".into(), other.to_string())),
    };
    match super::members(on).as_deref() {
        Some([one]) => constant(one),
        Some(several) => set(several
            .iter()
            .map(|on| constant(on))
            .collect::<Result<Vec<_>, _>>()?),
        None => constant(on),
    }
}

/// What is found of a rule while its parts are read.
struct Making {
    /// The premises that say what a place has no room for: the type of a
    /// variable in a list, the record a fold picks one of, and a part of a list
    /// that a definition says no other way ([`Making::data`]).
    beside: Vec<Value>,
    /// Every variable the rule names, and each made for it here.
    taken: BTreeSet<String>,
}

impl Making {
    /// The premises that must hold and those that must not, in one set.
    fn members(&mut self, when: &[Premise], unless: &[Vec<Premise>]) -> Result<Vec<Value>, Error> {
        let mut members = Vec::new();
        for premise in when {
            members.extend(self.premise(premise)?);
        }
        for absent in unless {
            let beside = self.beside.len();
            let mut premises: Vec<Value> = Vec::new();
            for one in absent {
                let premise = self.premise(one)?;
                // One `unless` is one premise, and what is said beside it would
                // have to hold.
                if self.beside.len() > beside {
                    return Err(unsaid(&one.form()));
                }
                premises.extend(premise.filter(|premise| !premises.contains(premise)));
            }
            // What must not hold together is a set, and one premise is said
            // alone.
            members.push(match premises.as_slice() {
                [] => continue,
                [one] => list([word("unless")?, one.clone()])?,
                _ => list([word("unless")?, set(premises)?])?,
            });
        }
        Ok(members)
    }

    /// The premise as a definition has it. `None` for one that says nothing,
    /// `(any ?x)`.
    fn premise(&mut self, premise: &Premise) -> Result<Option<Value>, Error> {
        match premise {
            Premise::Fact(fact) => {
                let mut fact = fact.clone();
                fact.is = open(&fact.is);
                self.fact(&fact, fact.layer.clone()).map(Some)
            }
            Premise::Type { kind, .. } if *kind == Syntax::Reference("any".into()) => Ok(None),
            Premise::Type { .. } => self.shape(&premise.form()).map(Some),
            Premise::Constraint { left, name, right } => {
                let right = match name.as_str() {
                    "=" => super::handler::encoded(right)?,
                    _ => right.clone(),
                };
                let left = match left {
                    Syntax::Map(cells) if name == "coalesce" => self.coalesced(cells)?,
                    left => self.shape(left)?,
                };
                let sides = [left, self.shape(&right)?];
                self.between(sides, name).map(Some)
            }
            Premise::Formula {
                input,
                name,
                output,
            }
            | Premise::Resolver {
                input,
                name,
                output,
            } => {
                // An entity is derived of a record, which is one value where
                // nothing is filled in, and any other formula has its cells
                // there.
                let input = match input {
                    Syntax::Map(_) if name == "entity-from" && !says_more(input) => {
                        quote(input.value()?)?
                    }
                    // A list of arguments is no value, also where each of them
                    // is one.
                    input if let Some(items) = arguments::items(name, input) => {
                        let items = items.iter().map(|item| self.shape(item));
                        composite(Composite::tuple(items.collect::<Result<Vec<_>, _>>()?))?
                    }
                    input => self.shape(input)?,
                };
                let sides = [input, self.shape(&given(name, output))?];
                self.between(sides, name).map(Some)
            }
        }
    }

    /// What a `coalesce` takes. A cell holds a term, so a list or a record is
    /// said beside it, and a set, which a premise takes apart, in the cell.
    fn coalesced(&mut self, cells: &[(Syntax, Syntax)]) -> Result<Value, Error> {
        let mut held = Vec::with_capacity(cells.len());
        for (key, cell) in cells {
            let made = self.shape(cell)?;
            let composite = matches!(cell, Syntax::Map(_) | Syntax::Tuple(_))
                || cell.applies() == Some(QUASIQUOTE);
            let beside = composite && says_more(cell) && !holds_set(cell);
            held.push((
                crate::syntax::key(key)?,
                match beside {
                    true => self.beside(made)?,
                    false => made,
                },
            ));
        }
        Composite::map(held)
            .map(Value::Composite)
            .map_err(|error| Error::Refused(error.to_string()))
    }

    fn between(&self, [left, right]: [Value; 2], name: &str) -> Result<Value, Error> {
        list([left, data::symbol(&full_of(short(name)))?, right])
    }

    /// A fact written, in the layer a rule of its kind says so.
    fn write(&mut self, fact: &Fact, deduces: bool) -> Result<Value, Error> {
        let memory = keyword(crate::primitive::MEMORY);
        let layer = match &fact.layer {
            layer if deduces && *layer == memory => Syntax::Blank,
            Syntax::Blank if !deduces => memory,
            layer => layer.clone(),
        };
        self.fact(fact, layer)
    }

    fn fact(&mut self, fact: &Fact, layer: Syntax) -> Result<Value, Error> {
        let the = match &fact.the {
            The::Attribute(attribute) => constant(&keyword(attribute))?,
            The::Entry { domain, key, by } => {
                let key = match key {
                    Syntax::Variable(_) | Syntax::Blank => self.shape(key)?,
                    key => match super::compile::key_name(key)? {
                        Some(name) => Value::String(name),
                        None => self.shape(key)?,
                    },
                };
                let mut entry = vec![("domain", constant(&keyword(domain))?), ("name", key)];
                if *by == Keyed::Position {
                    entry.push(("by", constant(&keyword("position"))?));
                }
                record(entry)?
            }
            The::Variable(name) => variable(name)?,
        };
        let is = self.held(&fact.is)?;
        let mut body = vec![("the", the), ("of", self.shape(&fact.of)?), ("is", is)];
        if let Some(deduced) = &fact.deduced {
            body.push(("deduced", self.shape(deduced)?));
        }
        let pick = data::symbol(&full_of(fact.selector.name()))?;
        list([self.shape(&layer)?, pick, record(body)?])
    }

    /// The value of a fact: a shape, or a fold.
    fn held(&mut self, is: &Syntax) -> Result<Value, Error> {
        let Some(fold @ ("count" | "distinct" | "max" | "min")) = is.applies() else {
            return self.shape(is);
        };
        let Some(operand) = is.operand() else {
            return self.shape(is);
        };
        let mut parts = vec![word(fold)?];
        let ranked = matches!(fold, "max" | "min");
        let mut fits = false;
        for (at, part) in operand.items.iter().enumerate() {
            parts.push(match part.as_label() {
                // `:by` and `:as` are words of the fold.
                Some(opens @ ("by" | crate::primitive::FITS)) if ranked && at > 0 => {
                    fits = opens == crate::primitive::FITS;
                    word(opens)?
                }
                _ if fits => self.shape(&places(part))?,
                _ if at == 0 && !matches!(part, Syntax::Variable(_)) => {
                    let picked = self.shape(part)?;
                    self.beside(picked)?
                }
                _ => self.shape(part)?,
            });
        }
        list(parts)
    }

    /// A variable that is `held`, which its own place has no room for: it is
    /// said beside it.
    fn beside(&mut self, held: Value) -> Result<Value, Error> {
        let name = (0..)
            .map(|at| format!("beside{at}"))
            .find(|name| self.taken.insert(name.clone()))
            .unwrap_or_default();
        let beside = self.between([variable(&name)?, held], "=")?;
        self.beside.push(beside);
        variable(&name)
    }

    /// What stands where a value does, outside a backtick.
    fn shape(&mut self, node: &Syntax) -> Result<Value, Error> {
        if let Some(inner) = super::option(node) {
            return list([word("option")?, self.shape(inner)?]);
        }
        if let Some((cases, of)) = super::listing(node) {
            let mut held = BTreeSet::new();
            for case in cases {
                match constant(&keyword(case))? {
                    Value::Entity(case) => held.insert(case),
                    _ => return Err(unsaid(node)),
                };
            }
            let held = held.into_iter().map(Value::Entity);
            return list([data::tuple(held)?, self.shape(of)?]);
        }
        if let Some((said, of)) = super::recorded(node) {
            let said = super::claim::Type::read(said).map_err(|_| unsaid(node))?;
            return list([record_type(&said.form())?, self.shape(of)?]);
        }
        if let Some((kind, of)) = super::typed(node) {
            return list([word(kind)?, self.shape(of)?]);
        }
        if let Some((kind, number)) = super::typed_number(node) {
            return list([word(kind)?, self.shape(number)?]);
        }
        match node {
            // A number a premise meets whatever its type is the number.
            Syntax::Application(_, operand) if node.applies() == Some("number") => {
                match operand.items.as_slice() {
                    [Syntax::Constant(value)] if value.data_type().is_number() => {
                        quote(value.clone())
                    }
                    _ => Err(unsaid(node)),
                }
            }
            Syntax::Application(_, operand) if node.applies() == Some("any") => {
                match operand.items.as_slice() {
                    [of] => self.shape(of),
                    _ => Err(unsaid(node)),
                }
            }
            Syntax::Application(_, operand) if node.applies() == Some(QUOTE) => {
                match operand.items.as_slice() {
                    [form] => quote(form.value()?),
                    _ => Err(unsaid(node)),
                }
            }
            Syntax::Application(_, operand) if node.applies() == Some(QUASIQUOTE) => {
                match operand.items.as_slice() {
                    [form] => self.quoted(form),
                    _ => Err(unsaid(node)),
                }
            }
            Syntax::Application(..) | Syntax::Said(..) => Err(unsaid(node)),
            Syntax::Variable(name) => variable(name),
            Syntax::Blank => word("_"),
            Syntax::Constant(value) => quote(value.clone()),
            Syntax::Reference(name) if name.contains('/') => quote(data::symbol(name)?),
            Syntax::Reference(_) => Err(unsaid(node)),
            Syntax::Tuple(items) => {
                let parts: Vec<&Syntax> = items.iter().collect();
                data::tuple(self.run(&parts, Self::shape)?)
            }
            Syntax::Map(_) if crate::select::is_set(node) => {
                let members = super::members(node).unwrap_or_default();
                if members.iter().any(|member| says_more(member)) {
                    return list([word(QUASIQUOTE)?, self.data(node)?]);
                }
                let held = members.into_iter().map(Syntax::value);
                quote(set(held.collect::<Result<Vec<_>, _>>()?)?)
            }
            Syntax::Map(entries) => self.entries(entries, Self::shape),
        }
    }

    /// A form after a backtick, where a shape stands. Of what is data a list and
    /// a set alone stand under a quasiquote, and a record and a tuple are the
    /// shapes they are, each part of them after the backtick still.
    fn quoted(&mut self, form: &Syntax) -> Result<Value, Error> {
        if !says_more(form) {
            return quote(form.value()?);
        }
        match form {
            Syntax::Variable(_) | Syntax::Blank => self.shape(form),
            Syntax::Tuple(items) => {
                let parts: Vec<&Syntax> = items.iter().collect();
                data::tuple(self.run(&parts, Self::quoted)?)
            }
            Syntax::Map(entries) if !crate::select::is_set(form) => {
                self.entries(entries, |made, held| match super::option(held) {
                    Some(_) if says_more(held) => made.shape(held),
                    _ => made.quoted(held),
                })
            }
            Syntax::Application(_, operand) if form.applies() == Some(TYPED) => {
                match operand.items.as_slice() {
                    [typed] => self.shape(typed),
                    _ => Err(unsaid(form)),
                }
            }
            _ => list([word(QUASIQUOTE)?, self.data(form)?]),
        }
    }

    /// The items of a list or a tuple, `... ?rest` as the two it is.
    fn run(
        &mut self,
        items: &[&Syntax],
        inside: fn(&mut Self, &Syntax) -> Result<Value, Error>,
    ) -> Result<Vec<Value>, Error> {
        let mut held = Vec::with_capacity(items.len());
        for item in items {
            match rest_of(item) {
                Some(taken) => held.extend([word(REST)?, inside(self, taken)?]),
                None => held.push(inside(self, item)?),
            }
        }
        Ok(held)
    }

    fn entries(
        &mut self,
        entries: &[(Syntax, Syntax)],
        inside: fn(&mut Self, &Syntax) -> Result<Value, Error>,
    ) -> Result<Value, Error> {
        let mut held = Vec::with_capacity(entries.len());
        for (key, value) in entries {
            let key = match key {
                Syntax::Reference(dots) if dots == REST => word(REST)?,
                key => crate::syntax::key(key)?,
            };
            held.push((key, inside(self, value)?));
        }
        Composite::map(held)
            .map(Value::Composite)
            .map_err(|error| Error::Refused(error.to_string()))
    }

    /// A part of a list or a set after a backtick: what it is as data, a variable
    /// of it bare and its type beside. Beside it stand as well what is data and
    /// would be read as a variable there, the `?t` of `'(app/do ?t)`, and a
    /// record with an entry of a type that may be missing.
    fn data(&mut self, node: &Syntax) -> Result<Value, Error> {
        if !says_more(node) {
            let value = node.value()?;
            return match marks(&value) {
                true => self.beside(quote(value)?),
                false => Ok(value),
            };
        }
        match node {
            Syntax::Variable(name) => variable(name),
            Syntax::Blank => word("_"),
            Syntax::Tuple(items) => {
                let parts: Vec<&Syntax> = items.iter().collect();
                data::tuple(self.run(&parts, Self::data)?)
            }
            Syntax::Map(_) if crate::select::is_set(node) => {
                let mut held = Vec::new();
                for member in super::members(node).unwrap_or_default() {
                    held.push(match rest_of(member) {
                        Some(taken) => list([word(REST)?, self.data(taken)?])?,
                        None => self.data(member)?,
                    });
                }
                set(held)
            }
            Syntax::Map(entries)
                if entries.iter().any(|(_, held)| {
                    super::option(held)
                        .is_some_and(|held| of_type(held).is_some() && says_more(held))
                }) =>
            {
                let record = self.quoted(node)?;
                self.beside(record)
            }
            // `(option ?x)` stands under its key as it does anywhere: it is a
            // list of the word and the variable.
            Syntax::Map(entries) => self.entries(entries, Self::data),
            Syntax::Application(_, operand) if node.applies() == Some(TYPED) => {
                let [typed] = operand.items.as_slice() else {
                    return Err(unsaid(node));
                };
                match of_type(typed) {
                    Some(of @ Syntax::Variable(_)) => {
                        let beside = self.shape(typed)?;
                        self.beside.push(beside);
                        self.data(of)
                    }
                    _ => Err(unsaid(node)),
                }
            }
            node if rest_of(node).is_some() => list(self.run(&[node], Self::data)?),
            Syntax::Application(operator, operand) => {
                let parts = operand.parts();
                let items: Vec<&Syntax> =
                    std::iter::once(&**operator).chain(parts.iter()).collect();
                list(self.run(&items, Self::data)?)
            }
            other => Err(unsaid(other)),
        }
    }
}

/// Whether `node` is or holds a set that says more than a value.
fn holds_set(node: &Syntax) -> bool {
    (crate::select::is_set(node) && says_more(node))
        || super::expand::children(node)
            .into_iter()
            .any(|(_, part)| holds_set(part))
}

/// The term of one typed by a word, by its cases or by a record.
fn of_type(node: &Syntax) -> Option<&Syntax> {
    let recorded = super::recorded(node).map(|(_, of)| of);
    recorded.or_else(|| super::typed(node).map(|(_, of)| of))
}

/// The type of a record, `{:x text :y (option natural)}`, as a definition says
/// it: a keyword is the entity it names, as where a term is typed by the word.
fn record_type(said: &Syntax) -> Result<Value, Error> {
    let kind = |said: &Syntax| match said {
        Syntax::Reference(name) if name == "keyword" => word("entity"),
        Syntax::Reference(name) => word(name),
        Syntax::Map(_) => record_type(said),
        said if let Some(cases) = super::cases(said) => {
            let cases = cases.into_iter().map(|case| constant(&keyword(case)));
            data::tuple(cases.collect::<Result<Vec<_>, _>>()?)
        }
        _ => Err(unsaid(said)),
    };
    let Syntax::Map(members) = said else {
        return Err(unsaid(said));
    };
    let mut held = Vec::with_capacity(members.len());
    for (key, member) in members {
        let member = match super::option(member) {
            Some(member) => list([word("option")?, kind(member)?])?,
            None => kind(member)?,
        };
        held.push((crate::syntax::key(key)?, member));
    }
    Composite::map(held)
        .map(Value::Composite)
        .map_err(|error| Error::Refused(error.to_string()))
}

/// `output`, what the formula `name` gives, as it is read: as the value of a
/// fact is ([`open`]), but for the cells of a source of rows, which are no
/// record.
pub(super) fn given(name: &str, output: &Syntax) -> Syntax {
    match crate::compile::cells(name) {
        Some(_) => output.clone(),
        None => open(output),
    }
}

/// The value a fact is read by, each record of it with `... _` where it says no
/// rest: an author reads the entries they name, whatever stands beside them,
/// and a definition says so. A record in a form after a backtick is all of it.
fn open(is: &Syntax) -> Syntax {
    match is {
        Syntax::Map(entries) if !crate::select::is_set(is) => {
            let rest = |key: &Syntax| matches!(key, Syntax::Reference(name) if name == REST);
            let mut held: Vec<_> = entries
                .iter()
                .map(|(key, value)| match rest(key) {
                    true => (key.clone(), value.clone()),
                    false => (key.clone(), open(value)),
                })
                .collect();
            if !entries.iter().any(|(key, _)| rest(key)) {
                held.push((Syntax::Reference(REST.into()), Syntax::Blank));
            }
            Syntax::Map(held)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, member)| (key.clone(), open(member)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(open).collect()),
        Syntax::Application(operator, operand) if rest_of(is).is_some() => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand.items.iter().map(open).collect(),
                terms: operand.terms.clone(),
            },
        ),
        other => other.clone(),
    }
}

/// What the value picked has to be, with no name in it: each variable is the
/// blank it stands for.
fn places(fits: &Syntax) -> Syntax {
    match fits {
        Syntax::Variable(_) => Syntax::Blank,
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(places).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, held)| (key.clone(), places(held)))
                .collect(),
        ),
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand.items.iter().map(places).collect(),
                terms: operand.terms.clone(),
            },
        ),
        other => other.clone(),
    }
}

/// Whether `value` holds a symbol that is read as a variable, a blank or a
/// `...` after a backtick.
fn marks(value: &Value) -> bool {
    match value {
        Value::Composite(held) => {
            held.items().any(|item| marks(&item))
                || held
                    .entries()
                    .any(|(key, item)| marks(&key) || marks(&item))
        }
        value => is_mark(value),
    }
}

fn is_mark(value: &Value) -> bool {
    data::spelled(value).is_some_and(|name| name.starts_with('?') || name == "_" || name == REST)
}

fn unsaid(node: &Syntax) -> Error {
    if let Syntax::Reference(name) = node {
        return Error::Unquoted(name.clone());
    }
    Error::Refused(format!("{node} has no place in a definition"))
}

fn word(word: &str) -> Result<Value, Error> {
    data::symbol(word)
}

/// The symbol a variable is: one of no domain, whatever its name holds.
fn variable(name: &str) -> Result<Value, Error> {
    data::symbol(&format!("/?{name}"))
}

fn constant(node: &Syntax) -> Result<Value, Error> {
    match node {
        Syntax::Constant(value) => Ok(value.clone()),
        other => Err(unsaid(other)),
    }
}

/// `value` where a term stands: under a quote where it would say something
/// else without.
fn quote(value: Value) -> Result<Value, Error> {
    match value {
        Value::Composite(_) => list([word(QUOTE)?, value]),
        _ if is_mark(&value) => list([word(QUOTE)?, value]),
        _ => Ok(value),
    }
}

fn list(items: impl IntoIterator<Item = Value>) -> Result<Value, Error> {
    composite(Composite::list(items))
}

fn set(members: Vec<Value>) -> Result<Value, Error> {
    composite(Composite::set(members))
}

fn record(entries: Vec<(&str, Value)>) -> Result<Value, Error> {
    composite(Composite::map(
        entries
            .into_iter()
            .map(|(key, value)| (Value::String(key.into()), value)),
    ))
}

fn composite(made: Result<Composite, dialog_corpus::CompositeError>) -> Result<Value, Error> {
    made.map(Value::Composite)
        .map_err(|error| Error::Refused(error.to_string()))
}
