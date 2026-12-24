//! The canonical names of a core form's variables, found from the value
//! alone: the engine's search (`rule::canonical::labelling`) given atoms
//! made of the value, and spellings compared by the value's own bytes.
//! Nothing here reads the engine's body or its wire form.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, anyhow, bail};
use dialog_corpus::Value;
use dialog_query::rule::canonical::{Atom, labelling};

use super::value::{Form, Layout, bytes, call, form, list, map, set, sym, tuple, word};

/// The name of the variable a value is. Two are not names to give:
/// `?this`, the entity every write of a rule is about, and `?#2`, a
/// layer slot of a concept premise, which is named by its place among
/// the concept's fields.
pub fn variable(value: &Value) -> Option<&str> {
    word(value).filter(|word| {
        word.len() > 1 && word.starts_with('?') && *word != "?this" && !word.starts_with("?#")
    })
}

pub fn quoted(parts: &[Value]) -> bool {
    matches!(parts, [operator, _] if word(operator) == Some("quote"))
}

/// `value` with every variable named as `name` says. Sets are made
/// again, so their order is that of the new names.
pub fn renamed(
    layout: Layout,
    value: &Value,
    name: &dyn Fn(&str) -> Result<String>,
) -> Result<Value> {
    let each = |values: &[Value]| -> Result<Vec<Value>> {
        values
            .iter()
            .map(|value| renamed(layout, value, name))
            .collect()
    };
    Ok(match form(layout, value) {
        Form::Scalar(scalar) => match variable(&scalar) {
            Some(variable) => sym(&name(variable)?)?,
            None => scalar,
        },
        Form::Call(parts) if quoted(&parts) => value.clone(),
        Form::Call(parts) => call(layout, each(&parts)?)?,
        Form::Tuple(items) => tuple(layout, each(&items)?)?,
        Form::Set(members) => set(each(&members)?)?,
        Form::Map(entries) => map(entries
            .iter()
            .map(|(key, value)| Ok((key.clone(), renamed(layout, value, name)?)))
            .collect::<Result<_>>()?)?,
    })
}

/// Every variable of `value` with where it stands, in the order of a
/// walk that no variable's name decides. A variable inside a set that
/// is not the rule's own has no such place, and is refused.
fn places(
    layout: Layout,
    value: &Value,
    path: &str,
    into: &mut Vec<(String, String)>,
) -> Result<()> {
    match form(layout, value) {
        Form::Scalar(scalar) => {
            if let Some(variable) = variable(&scalar) {
                into.push((path.to_string(), variable.to_string()));
            }
        }
        Form::Call(parts) if quoted(&parts) => {}
        Form::Call(parts) | Form::Tuple(parts) => {
            for (at, part) in parts.iter().enumerate() {
                places(layout, part, &format!("{path}/{at:04}"), into)?;
            }
        }
        Form::Set(members) => {
            let before = into.len();
            for member in &members {
                places(layout, member, path, into)?;
            }
            if into.len() > before {
                bail!("a variable inside a set of a premise");
            }
        }
        Form::Map(entries) => {
            for (key, value) in &entries {
                let key = bytes(key)
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>();
                places(layout, value, &format!("{path}/{key}"), into)?;
            }
        }
    }
    Ok(())
}

/// The atoms of a core form: each member of each set its struct holds
/// (a premise, a write), and each other entry whole.
pub fn atoms(layout: Layout, value: &Value) -> Result<(Vec<String>, Vec<Atom>)> {
    let Form::Call(parts) = form(layout, value) else {
        bail!("a rule is a call");
    };
    let [_, held] = parts.as_slice() else {
        bail!("a rule is a word and a struct");
    };
    let Form::Map(entries) = form(layout, held) else {
        bail!("a rule holds a struct");
    };
    let hole = |_: &str| Ok("?".to_string());
    let mut locals = BTreeSet::new();
    let mut atoms = Vec::new();
    for (key, entry) in &entries {
        let members = match form(layout, entry) {
            Form::Set(members) => members,
            _ => vec![entry.clone()],
        };
        for member in members {
            let mut slots = Vec::new();
            places(layout, &member, "", &mut slots)?;
            slots.sort();
            locals.extend(slots.iter().map(|(_, name)| name.clone()));
            let shape = bytes(&list(vec![key.clone(), renamed(layout, &member, &hole)?])?);
            atoms.push(Atom { shape, slots });
        }
    }
    Ok((locals.into_iter().collect(), atoms))
}

/// The value with its variables named `?0`, `?1`, by the engine's
/// search over the value's own atoms; `None` where the search is
/// refused for its bound.
pub fn canonical(layout: Layout, value: &Value) -> Result<Option<Value>> {
    let (locals, atoms) = atoms(layout, value)?;
    let under = |names: &BTreeMap<String, String>| -> Result<Value> {
        renamed(layout, value, &|name| {
            names
                .get(name)
                .cloned()
                .ok_or_else(|| anyhow!("`{name}` was given no name"))
        })
    };
    let names = labelling(
        &locals,
        &atoms,
        |classes| -> Result<BTreeMap<String, String>> {
            Ok(classes
                .iter()
                .flatten()
                .enumerate()
                .map(|(index, local)| (local.clone(), format!("?{index}")))
                .collect())
        },
        |names| Ok(bytes(&under(names)?)),
    )?;
    names.map(|names| under(&names)).transpose()
}

/// `value` with its variables under other names, a different set of
/// them for each `seed`.
pub fn scrambled(layout: Layout, value: &Value, seed: usize) -> Result<Value> {
    renamed(layout, value, &|name| {
        let number: usize = name[1..].parse().unwrap_or(name.len());
        Ok(format!("?v{}", (number + 1) * (seed * 2 + 7919) % 10007))
    })
}
