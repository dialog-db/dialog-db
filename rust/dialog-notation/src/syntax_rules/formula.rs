//! The matcher and the filler of [`crate::pattern`] as the formulas
//! `syntax/match` and `syntax/fill`, which the engine declares
//! (`dialog_query::supplied`) and a lowered rule asks.
//!
//! `syntax/match` is given a form, as the value its tree is kept as,
//! and a pattern, as its text, and gives a record for each way the pattern matches
//! the form ([`crate::pattern::every`]). A record holds, under the name
//! of each variable, what it took:
//!
//! | the variable took | the field holds |
//! |---|---|
//! | one form | the form, as data |
//! | the parts a `... ?rest` took | a list of forms, as data |
//! | the named parts or the entries a `... ?rest` took | a record of forms, under `...rest`; under `rest` too where `rest` took no parts with no name |
//!
//! A variable the form leaves unbound, the pattern of a named part the
//! form leaves out, has no field.
//!
//! A pattern and a template are given as text and not as the value
//! of their tree: that value keeps a set's members in an order of its
//! own, and `#{?first ... ?others}` says which member follows `...` by
//! where it is written.
//!
//! `syntax/fill` is given a template as its text and what its variables
//! hold: a record such as `syntax/match` gives, or a list of records, a
//! later one's fields standing over an earlier one's. A field is read
//! by what it holds: a list is the parts a rest took; a set, which is
//! what a premise that gathers binds, is those parts where the template
//! writes the variable after `...` and the set of them where it writes
//! it alone; a record that is no form is the named parts a rest took;
//! anything else is one form. A template that cannot be filled gives a
//! node of type `:refused` saying why, which the driver reads as a
//! refusal of the form, so that one form's failure fails no query.
//!
//! Both are functions of their two values alone. A set's members are
//! tried and built in the order a stored set keeps them
//! ([`Order::Ranked`]): the order they were written in is not kept in
//! the value.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use dialog_corpus::Value;
use dialog_query::error::EvaluationError;
use dialog_query::supplied::{FILL, MATCH, SyntaxFill, SyntaxMatch};

use crate::pattern::every::{GaveUp, MOST, every};
use crate::pattern::{Binding, Bindings, Order, REST, bounded, fill_in, row_key};
use crate::phase::expand::FORM_WORK;
use crate::syntax::Syntax;
use crate::{Error, data};

/// The type of the node `syntax/fill` gives where a template cannot be
/// filled.
pub const REFUSED: &str = "refused";

/// Hold the notation's code for `syntax/match` and `syntax/fill` in
/// `env`, the environment queries run in.
pub fn supply(env: &(impl dialog_common::Holds + ?Sized)) {
    dialog_query::supplied::supply_match(env, Arc::new(Match::default()));
    dialog_query::supplied::supply_fill(env, Arc::new(Fill::default()));
}

/// The trees read from the texts a rule holds as constants: a pattern
/// or a template is read once, not once a form.
#[derive(Debug, Default)]
struct Read {
    held: Mutex<Vec<(String, Arc<Syntax>)>>,
}

impl Read {
    fn tree(&self, value: &Value) -> Result<Arc<Syntax>, Error> {
        let Value::String(text) = value else {
            return Err(Error::Read("it is not given as text".into()));
        };
        let mut held = match self.held.lock() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some((_, tree)) = held.iter().find(|(known, _)| known == text) {
            return Ok(tree.clone());
        }
        let mut trees = crate::parse(text)?;
        let tree = match trees.len() {
            1 => Arc::new(trees.remove(0)),
            count => return Err(Error::Read(format!("it reads as {count} forms"))),
        };
        held.push((text.clone(), tree.clone()));
        Ok(tree)
    }
}

/// The tree `value` keeps, a variable the notation made among them: a
/// form a rule concluded may hold one. A value that is no node is the
/// constant it is.
fn form(value: &Value) -> Result<Syntax, Error> {
    match value {
        Value::Composite(_) => crate::syntax::kept(value),
        other => Ok(Syntax::Constant(other.clone())),
    }
}

fn gave_up(formula: &str, reason: impl std::fmt::Display) -> EvaluationError {
    EvaluationError::GaveUp {
        formula: formula.into(),
        reason: reason.to_string(),
    }
}

/// `syntax/match`: every way a pattern matches a form.
#[derive(Debug, Default)]
pub struct Match {
    patterns: Read,
}

impl SyntaxMatch for Match {
    fn matched(&self, tree: &Value, pattern: &Value) -> Result<Vec<Value>, EvaluationError> {
        let pattern = self
            .patterns
            .tree(pattern)
            .map_err(|error| gave_up(MATCH, format!("the pattern is no form: {error}")))?;
        // A value that is no form is matched by no pattern.
        let Ok(tree) = form(tree) else {
            return Ok(Vec::new());
        };
        let (found, _) = bounded(FORM_WORK, 0, || every(&tree, &pattern, Order::Ranked));
        let found = found.map_err(|why| {
            gave_up(
                MATCH,
                match why {
                    GaveUp::Budget => format!(
                        "matching {pattern} against a form took more than the work one form \
                         is given"
                    ),
                    GaveUp::Ways => format!(
                        "{pattern} matches a form in more than {MOST} ways: name fewer \
                         members of a set in one pattern"
                    ),
                },
            )
        })?;
        found
            .iter()
            .map(|bindings| record(bindings).map_err(|error| gave_up(MATCH, error)))
            .collect()
    }
}

/// The record of `bindings` (see the [module](self)).
fn record(bindings: &Bindings) -> Result<Value, Error> {
    let mut fields: Vec<(String, Value)> = Vec::with_capacity(bindings.len());
    for (name, binding) in bindings {
        let value = match binding {
            Binding::One(tree) => tree.value()?,
            Binding::Many(trees) => data::list(
                trees
                    .iter()
                    .map(Syntax::value)
                    .collect::<Result<Vec<_>, _>>()?,
            )?,
            Binding::Row(row) => data::map(
                row.iter()
                    .map(|(label, tree)| Ok((label.clone(), tree.value()?)))
                    .collect::<Result<Vec<_>, Error>>()?,
            )?,
        };
        // The named parts a rest took are read by the rest's own name
        // where it took nothing else.
        if let Some(own) = name.strip_prefix(REST)
            && !bindings.contains_key(own)
        {
            fields.push((own.to_string(), value.clone()));
        }
        fields.push((name.clone(), value));
    }
    data::map(fields)
}

/// `syntax/fill`: a template filled from what its variables hold.
#[derive(Debug, Default)]
pub struct Fill {
    templates: Read,
}

impl SyntaxFill for Fill {
    fn fill(&self, template: &Value, with: &Value) -> Result<Value, EvaluationError> {
        let template = self
            .templates
            .tree(template)
            .map_err(|error| gave_up(FILL, format!("the template is no form: {error}")))?;
        let made = bindings(with, &template).and_then(|bindings| {
            // A variable the template alone names is renamed by what it
            // is filled with, so that two forms' are two variables.
            let tag: String = with
                .reference()
                .as_bytes()
                .iter()
                .take(5)
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let (made, ran_out) = bounded(FORM_WORK, 0, || {
                fill_in(&template, &bindings, &tag, Order::Ranked)
            });
            match ran_out {
                true => Err(Error::Refused(format!(
                    "filling {template} took more than the work one form is given"
                ))),
                false => made?.value(),
            }
        });
        let refused = |error: Error| -> Result<Value, Error> {
            data::map([
                ("type", crate::syntax::entity(&format!("{REFUSED}:"))?),
                ("message", data::text(error.to_string())),
            ])
        };
        made.or_else(refused).map_err(|error| gave_up(FILL, error))
    }
}

/// The names of the variables `template` writes after `...`, or inside
/// what it writes after one: each takes several.
fn spliced(template: &Syntax, names: &mut Vec<String>) {
    let run = |parts: &[&Syntax], names: &mut Vec<String>| {
        let mut rest = false;
        for part in parts {
            match rest {
                true => part.variables(names),
                false => spliced(part, names),
            }
            rest = matches!(part, Syntax::Reference(name) if name == REST);
        }
    };
    match template {
        Syntax::Application(operator, operand) => {
            spliced(operator, names);
            run(&operand.items.iter().collect::<Vec<_>>(), names);
            operand.terms.values().for_each(|term| spliced(term, names));
        }
        Syntax::Map(entries) if crate::select::is_set(template) => {
            run(
                &entries.iter().map(|(_, member)| member).collect::<Vec<_>>(),
                names,
            );
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                match matches!(key, Syntax::Reference(name) if name == REST) {
                    true => value.variables(names),
                    false => {
                        spliced(key, names);
                        spliced(value, names);
                    }
                }
            }
        }
        Syntax::Tuple(items) => run(&items.iter().collect::<Vec<_>>(), names),
        _ => {}
    }
}

/// Whether `value` is a node of a tree: a record that says its `type`
/// by a value that is no composite.
fn is_node(value: &Value) -> bool {
    matches!(
        data::entries(value),
        Ok(Some(fields)) if fields.get("type").is_some_and(|kind| !matches!(kind, Value::Composite(_)))
    )
}

/// What the variables of `template` hold, read from `with` (see the
/// [module](self)).
fn bindings(with: &Value, template: &Syntax) -> Result<Bindings, Error> {
    let records: Vec<Value> = match with {
        Value::Composite(composite) if composite.is_list() => composite.items().collect(),
        other => vec![other.clone()],
    };
    let mut several = Vec::new();
    spliced(template, &mut several);
    let trees = |value: &Value| -> Result<Vec<Syntax>, Error> {
        data::items(value)?
            .unwrap_or_default()
            .iter()
            .map(form)
            .collect()
    };
    let row = |value: &Value| -> Result<BTreeMap<String, Syntax>, Error> {
        let Some(fields) = data::entries(value)? else {
            return Err(Error::Read(
                "the named parts a rest took are no record".into(),
            ));
        };
        fields
            .iter()
            .map(|(label, tree)| Ok((label.to_string(), form(tree)?)))
            .collect()
    };
    let mut bindings = Bindings::new();
    for record in &records {
        let Some(fields) = data::entries(record)? else {
            return Err(Error::Read(
                "what a template is filled with is no record of what its variables hold".into(),
            ));
        };
        for (name, value) in fields.iter() {
            if name.starts_with(REST) {
                bindings.insert(name.to_string(), Binding::Row(row(value)?));
                continue;
            }
            match value {
                Value::Composite(composite) if composite.is_list() => {
                    bindings.insert(name.to_string(), Binding::Many(trees(value)?));
                }
                Value::Composite(composite) if composite.is_set() => {
                    let members = trees(value)?;
                    let binding = match several.iter().any(|spliced| spliced == name) {
                        true => Binding::Many(members),
                        false => Binding::One(crate::phase::set(members)),
                    };
                    bindings.insert(name.to_string(), binding);
                }
                Value::Composite(_) if !is_node(value) => {
                    bindings.insert(row_key(name), Binding::Row(row(value)?));
                }
                _ => {
                    bindings.insert(name.to_string(), Binding::One(form(value)?));
                }
            }
        }
    }
    Ok(bindings)
}
