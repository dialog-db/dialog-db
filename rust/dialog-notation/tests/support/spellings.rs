//! The spellings of one program: its premises in every order, as written
//! and with each variable renamed, which every test that no order and no
//! name changes a meaning shares.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

/// Every order of `premises`.
pub fn orders(premises: &[&str]) -> Vec<Vec<String>> {
    let Some((first, rest)) = premises.split_first() else {
        return vec![Vec::new()];
    };
    let mut all = Vec::new();
    for order in orders(rest) {
        for at in 0..=order.len() {
            let mut order = order.clone();
            order.insert(at, first.to_string());
            all.push(order);
        }
    }
    all
}

/// `text` with each `?name` in `names` named as `names` says.
pub fn renamed(text: &str, names: &BTreeMap<String, String>) -> String {
    let mut parts = text.split('?');
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let end = part
            .find(|c: char| !c.is_alphanumeric())
            .unwrap_or(part.len());
        let (name, rest) = part.split_at(end);
        out.push('?');
        out.push_str(names.get(name).map_or(name, String::as_str));
        out.push_str(rest);
    }
    out
}

/// A name for each variable of `text`, in the reverse of their
/// alphabetical order.
pub fn reversed(text: &str) -> BTreeMap<String, String> {
    let names: BTreeSet<String> = text
        .split('?')
        .skip(1)
        .map(|part| {
            part.chars()
                .take_while(|c| c.is_alphanumeric())
                .collect::<String>()
        })
        .filter(|name| !name.is_empty())
        .collect();
    let count = names.len();
    names
        .into_iter()
        .enumerate()
        .map(|(at, name)| (name, format!("v{:03}", count - at)))
        .collect()
}

/// Each spelling of `form` with `premises` at its `%`: in every order, as
/// written and renamed; beside the names each variable was given.
pub fn spellings(form: &str, premises: &[&str]) -> Vec<(String, BTreeMap<String, String>)> {
    let mut all = Vec::new();
    for names in [
        BTreeMap::new(),
        reversed(&format!("{form} {}", premises.join(" "))),
    ] {
        for order in orders(premises) {
            let document = form.replace('%', &order.join(" "));
            all.push((renamed(&document, &names), names.clone()));
        }
    }
    all
}
