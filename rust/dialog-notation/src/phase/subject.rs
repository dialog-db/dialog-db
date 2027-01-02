//! The entity of a fact written with no subject.
//!
//! `(:todo/create! {:title "milk"})` names no entity: it is the fact of
//! the entity its relation and value derive, the one the engine's
//! `entity-from` gives `{:relation … :payload …}`. This is the one place
//! a fact is given it, wherever one is written: in a rule's head, in a
//! top-level `(assert …)`, as a command on its own, and in a value a rule
//! binds, as a handler in markup is. So one relation and one value are
//! one entity, whichever of them writes it.
//!
//! In a rule the entity is a variable of its own, and what derives it a
//! premise after the rule's others:
//!
//! ```clj
//! (?invocation :todo/create! {:title ?title})
//! ({:relation :todo/create! :payload {:title ?title}} entity-from ?invocation)
//! ```
//!
//! A write made once has no premises, and its entity is worked out where
//! it is written ([`settle`]).
//!
//! An `assert` with no subject says where its fact goes, by a `!` or an `:in`:
//! one that says neither is refused, [`Error::PlaceUnsaid`].
//!
//! A `retract` names what it retracts: one written with no subject is
//! refused where it is resolved, [`Error::Subjectless`], and a command is
//! refused however it is named, [`Error::Unsupported`].

use std::collections::BTreeSet;

use dialog_corpus::{Entity, Value};

use crate::Error;
use crate::syntax::{Parameters, Syntax};

use super::core::{Core, Kind, Member};
use super::primitive::{Definition, Fact, Premise, The};
use super::{Refusal, subjectless_value};

/// A core form with every fact it writes given its entity, and the
/// variables those entities are named by, which no document wrote.
pub(crate) struct Given {
    pub core: Core,
    names: Vec<String>,
}

impl Given {
    /// `error` with each fact given an entity here said as it is written,
    /// `(:todo/create! {…})`, and not by the variable made for it.
    pub(crate) fn said(&self, error: Error) -> Error {
        if self.names.is_empty() {
            return error;
        }
        error.said(&|text| {
            self.names.iter().fold(text.to_string(), |text, name| {
                text.replace(&format!("(?{name} "), "(")
            })
        })
    }
}

/// `core` with each fact it asserts with no subject, and each one a value
/// among its premises holds, given the entity its relation and value
/// derive, and what derives each among its premises.
pub(crate) fn given(core: &Core) -> Given {
    let mut core = core.clone();
    let mut names = Names::of(&core);
    let mut derived = Vec::new();
    let mut derive = |form: &Syntax, at: &Member| -> Option<Syntax> {
        let (fact, derivation) = names.give(form)?;
        derived.push(Member {
            form: derivation,
            at: at.at.clone(),
            pair: at.pair,
            made: true,
        });
        Some(fact)
    };
    for member in &mut core.when {
        let Some((left, "=", right)) = super::formula_parts(&member.form) else {
            continue;
        };
        // A handler says no layer (R50): one that does is given no entity,
        // and is refused where it is resolved.
        let held = held(right, &mut |form| match super::applied_layer(form) {
            Some(_) => None,
            None => derive(form, member),
        });
        if held != *right {
            member.form = super::apply_parts(left.clone(), "=", held);
        }
    }
    for member in &mut core.assert {
        if let Some(fact) = derive(&member.form, member) {
            member.form = fact;
            // Its parts are not where the fact as written has them, so
            // what is refused of one is said at the fact.
            member.made = true;
        }
    }
    core.when.extend(derived);
    Given {
        core,
        names: names.made,
    }
}

/// `value` with each fact an entry of a map in it holds with no subject,
/// a handler in markup, as `give` makes it. What is held in a list, a map
/// or a spread of rows is looked through.
fn held(value: &Syntax, give: &mut dyn FnMut(&Syntax) -> Option<Syntax>) -> Syntax {
    match value {
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(|item| held(item, give)).collect()),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, entry)| {
                    let entry = give(entry).unwrap_or_else(|| held(entry, give));
                    (key.clone(), entry)
                })
                .collect(),
        ),
        Syntax::Application(operator, operand) if crate::view::shape::spread::is_rows(value) => {
            Syntax::Application(
                operator.clone(),
                Parameters {
                    items: operand.items.iter().map(|item| held(item, give)).collect(),
                    terms: Default::default(),
                },
            )
        }
        other => other.clone(),
    }
}

/// `definition`, a write made once, with the entity of each fact worked
/// out: its premises are what derives them ([`given`]), from constants
/// alone. `written` is the write as written. A variable that leaves an
/// entity open is refused, in what is asserted and what is retracted: a
/// write made once has no premise to bind it.
pub(crate) fn settle(definition: &mut Definition, written: &Core) -> Result<(), Refusal> {
    let derivations = std::mem::take(&mut definition.when);
    for (fact, member) in definition.assert.iter_mut().zip(&written.assert) {
        let Syntax::Variable(_) = &fact.of else {
            continue;
        };
        let Some(derivation) = derivations.iter().find(
            |premise| matches!(premise, Premise::Formula { output, .. } if *output == fact.of),
        ) else {
            continue;
        };
        let refused = |error| (member.at.clone(), error);
        match super::compile::derived(derivation).map_err(refused)? {
            Some(entity) => fact.of = Syntax::Constant(Value::Entity(entity)),
            None => {
                return Err(refused(Error::Refused(format!(
                    "{} is written once and leaves part of it open: a top-level `assert` has no \
                     premise to bind a variable, so write the value out",
                    member.form
                ))));
            }
        }
    }
    let asserted = definition.assert.iter().zip(&written.assert);
    let retracted = definition.retract.iter().zip(&written.retract);
    for (fact, member) in asserted.chain(retracted) {
        // `_` in a retract is every entity, a pattern and not left open.
        let every = written.kind == Kind::Retract && fact.of == Syntax::Blank;
        if !every && matches!(fact.of, Syntax::Variable(_) | Syntax::Blank) {
            // Its entity written out, the retract of a command is refused
            // all the same, so that is what is said of it.
            if written.kind == Kind::Retract && super::compile::control(fact) {
                let form = format!("(retract {})", member.form);
                return Err((member.at.clone(), super::compile::retracts_a_command(&form)));
            }
            return Err((
                member.at.clone(),
                Error::Refused(format!(
                    "{} is written once and leaves its entity open: this `{}` has no premise to \
                     bind a variable, so write the entity out{}",
                    member.form,
                    written.kind.word(),
                    match written.kind {
                        // A deduction concludes no command.
                        Kind::Assert if super::compile::control(fact) => {
                            ", or invoke it from a rule whose premises bind it, \
                             `(rule premise… (assert FACT))`"
                        }
                        Kind::Assert => {
                            ", or add the premises that say when it holds, `(rule (deduce HEAD) premise…)`"
                        }
                        _ => "",
                    }
                )),
            ));
        }
    }
    Ok(())
}

/// Whether the entity of `fact`, a resolved write, is the one its
/// relation and value derive.
pub(crate) fn derives(fact: &Fact) -> bool {
    let (The::Attribute(the), Syntax::Constant(Value::Entity(held))) = (&fact.the, &fact.of) else {
        return false;
    };
    matches!(entity(the, &fact.is), Ok(Some(entity)) if entity == *held)
}

/// The entity the attribute `the` and the value `is` derive, where the
/// value is written out: `None` where a variable leaves part of it open.
pub(crate) fn entity(the: &str, is: &Syntax) -> Result<Option<Entity>, Error> {
    let derivation = super::claim::invocation(the, is, &Syntax::Variable("invocation".into()));
    super::compile::derived(&derivation)
}

/// The names the entities of a form are derived into: `?invocation`,
/// `?invocation-2`, …, each one no variable of the form has. A handler is
/// kept in a stored value with its entity's variable
/// ([`super::handler`]), so it is a name that reads back.
struct Names {
    used: BTreeSet<String>,
    made: Vec<String>,
}

impl Names {
    /// The names no variable of `core` has.
    fn of(core: &Core) -> Self {
        let mut names = Vec::new();
        for member in [&core.when, &core.assert, &core.retract]
            .into_iter()
            .chain(&core.unless)
            .flatten()
        {
            member.form.variables(&mut names);
        }
        Names {
            used: names.into_iter().collect(),
            made: Vec::new(),
        }
    }

    fn next(&mut self) -> Syntax {
        let name = (1..)
            .map(|at| match at {
                1 => "invocation".to_string(),
                at => format!("invocation-{at}"),
            })
            .find(|name| !self.used.contains(name))
            .unwrap_or_default();
        self.used.insert(name.clone());
        self.made.push(name.clone());
        Syntax::Variable(name)
    }

    /// The fact `form` is, where it is written with no subject, of an
    /// entity named here, and the premise that derives the entity.
    fn give(&mut self, form: &Syntax) -> Option<(Syntax, Syntax)> {
        let payload = subjectless_value(form)?;
        let Syntax::Application(relation, _) = form else {
            return None;
        };
        let entity = self.next();
        let derivation = super::apply_parts(
            Syntax::Map(vec![
                (Syntax::Reference("relation".into()), (**relation).clone()),
                (Syntax::Reference("payload".into()), payload.clone()),
            ]),
            "entity-from",
            entity.clone(),
        );
        let mut items = vec![(**relation).clone(), payload];
        // The layer is where the fact is, and no part of what it is: one
        // relation and one value are one entity in every layer.
        if let Some(layer) = super::applied_layer(form) {
            items.extend([super::keyword("in"), layer.clone()]);
        }
        let fact = Syntax::Application(
            Box::new(entity),
            Parameters {
                items,
                terms: Default::default(),
            },
        );
        Some((fact, derivation))
    }
}
