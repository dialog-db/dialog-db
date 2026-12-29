//! A stored rule shown with the marks its author writes. What is stored has
//! none: [`super::taken`] takes them off, and this puts them back.

use std::collections::{BTreeMap, BTreeSet};

use crate::pattern::replaced;
use crate::phase::optional::plain;
use crate::phase::primitive::{Definition, Premise};
use crate::phase::{SOME, apply, is_data, member, option, some, wrapped};
use crate::syntax::Syntax;
use crate::view::shape::is_there;

/// `shown`, a stored rule, with the mark on each variable that may be missing
/// where a rule has to say what is done without it, as its author writes it.
/// `None` where nothing in it may be missing.
pub(crate) fn marked(shown: &Definition) -> Option<Definition> {
    let written = unmade(shown);
    let shown = written.as_ref().unwrap_or(shown);
    unmarked(shown).or(written)
}

/// `shown` without the premises made for its marks ([`super::taken`]), each written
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

/// The two variables of `premise`, an equality that `excluded` wrote.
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
