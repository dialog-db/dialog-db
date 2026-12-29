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
use crate::syntax::Syntax;

use super::core::Kind;
use super::primitive::{self, Fact, Premise, The};
use super::{keyword, member};

/// The definition `rule` is.
pub fn defined(rule: &primitive::Definition) -> Result<Definition, Error> {
    let deduces = rule.kind == Kind::Deduce;
    let mut named = Vec::new();
    rule.form().variables(&mut named);
    let mut made = Making {
        beside: Vec::new(),
        taken: named.into_iter().collect(),
    };
    let mut when = Vec::new();
    for premise in &rule.when {
        when.extend(made.premise(premise)?);
    }
    for premise in &rule.unless {
        if let Some(premise) = made.premise(premise)? {
            when.push(list([word("unless")?, premise])?);
        }
    }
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
    /// The premises that say what the place of a variable has no room for: its
    /// type where it stands in a list, and the record a fold picks one of.
    beside: Vec<Value>,
    /// Every variable the rule names, and each made for it here.
    taken: BTreeSet<String>,
}

impl Making {
    /// The premise as a definition has it. `None` for one that says nothing,
    /// `(any ?x)`.
    fn premise(&mut self, premise: &Premise) -> Result<Option<Value>, Error> {
        match premise {
            Premise::Fact(fact) => {
                let mut fact = fact.clone();
                fact.is = open(&fact.is);
                self.fact(&fact, fact.layer.clone()).map(Some)
            }
            Premise::Type { kind, .. } if kind == "any" => Ok(None),
            Premise::Type { .. } => self.shape(&premise.form()).map(Some),
            Premise::Constraint { left, name, right } => {
                let right = match name.as_str() {
                    "=" => super::handler::encoded(right)?,
                    _ => right.clone(),
                };
                let sides = [self.shape(left)?, self.shape(&right)?];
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
                // One input stands bare, whichever way it was written.
                let input = match input {
                    Syntax::Map(entries) => match entries.as_slice() {
                        [(key, of)] if member(key) == Some("of") && name != "entity-from" => of,
                        _ => input,
                    },
                    _ => input,
                };
                // An entity is derived of a record, which is one value where
                // nothing is filled in, and any other formula has its cells
                // there.
                let input = match input {
                    Syntax::Map(_) if name == "entity-from" && !says_more(input) => {
                        quote(input.value()?)?
                    }
                    _ => self.shape(input)?,
                };
                let sides = [input, self.shape(output)?];
                self.between(sides, name).map(Some)
            }
        }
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
        let Some(fold @ ("count" | "distinct" | "max" | "min" | LIST)) = is.applies() else {
            return self.shape(is);
        };
        let Some(operand) = is.operand() else {
            return self.shape(is);
        };
        let mut parts = vec![word(fold)?];
        let ranked = matches!(fold, "max" | "min" | LIST);
        for (at, part) in operand.items.iter().enumerate() {
            parts.push(match part.as_label() {
                // `:by` and `:as` are words of the fold.
                Some(opens @ ("by" | crate::primitive::FITS)) if ranked && at > 0 => word(opens)?,
                _ if at == 0 && !matches!(part, Syntax::Variable(_)) => self.named(part)?,
                _ => self.shape(part)?,
            });
        }
        list(parts)
    }

    /// A variable that is `picked`, a record a fold picks one of: a fold is of a
    /// variable, and the record is said beside it.
    fn named(&mut self, picked: &Syntax) -> Result<Value, Error> {
        let name = (0..)
            .map(|at| format!("picked{at}"))
            .find(|name| self.taken.insert(name.clone()))
            .unwrap_or_default();
        let sides = [variable(&name)?, self.shape(picked)?];
        let beside = self.between(sides, "=")?;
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
        if let Some((kind, of)) = super::typed(node) {
            return list([word(kind)?, self.shape(of)?]);
        }
        if let Some((kind, number)) = super::typed_number(node) {
            return list([word(kind)?, self.shape(number)?]);
        }
        match node {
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
                    [form] if !says_more(form) => quote(form.value()?),
                    // Of what is data, a list and a set alone stand under a
                    // quasiquote.
                    [form @ (Syntax::Tuple(_) | Syntax::Variable(_) | Syntax::Blank)] => {
                        self.shape(form)
                    }
                    [form @ Syntax::Map(_)] if !crate::select::is_set(form) => self.shape(form),
                    [form] => list([word(QUASIQUOTE)?, self.data(form)?]),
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

    /// A part of a form after a backtick: what it is as data, a variable of it
    /// bare and its type beside.
    fn data(&mut self, node: &Syntax) -> Result<Value, Error> {
        if !says_more(node) {
            return node.value();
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
            Syntax::Map(entries) => self.entries(entries, Self::data),
            Syntax::Application(_, operand) if node.applies() == Some(TYPED) => {
                let [typed] = operand.items.as_slice() else {
                    return Err(unsaid(node));
                };
                match super::typed(typed) {
                    Some((_, of @ Syntax::Variable(_))) => {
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
            crate::syntax::Parameters {
                items: operand.items.iter().map(open).collect(),
                terms: operand.terms.clone(),
            },
        ),
        other => other.clone(),
    }
}

fn unsaid(node: &Syntax) -> Error {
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
    let marks = data::spelled(&value)
        .is_some_and(|name| name.starts_with('?') || name == "_" || name == REST);
    match value {
        Value::Composite(_) => list([word(QUOTE)?, value]),
        _ if marks => list([word(QUOTE)?, value]),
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
