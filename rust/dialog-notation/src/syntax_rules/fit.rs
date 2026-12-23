//! A form read once, and a template filled once, as trees.
//!
//! The driver holds each form as a tree. What a rule's pattern says of
//! a form is decided here, over the tree, once for each pattern of the
//! form's word: [`fits`] gives each way the form fits the pattern, with
//! what every variable of the pattern takes. The driver keeps what the
//! rest of a rule reads as facts of the form, and the lowered rule reads
//! those facts.
//!
//! A template of a conclusion about syntax is filled here too
//! ([`fill`]): the lowered rule concludes what its premises bound, and
//! the form is built from the template as a tree, with the parts the
//! pattern took never leaving the tree they were read from.
//!
//! Both say what the engine says of the value a tree is kept as
//! ([`Syntax::value`]): two trees are one where their values are
//! ([`alike`]), whatever order a set or a struct was written in.

use std::collections::BTreeMap;

use dialog_corpus::Value;

use super::lower::{dots, fixed, struct_call};
use crate::pattern::REST;
use crate::syntax::{Parameters, Syntax, tagged};
use crate::{Error, data, phase, select};

/// What a variable of a pattern took, a part of the form it was read
/// from.
#[derive(Clone, Debug)]
pub(super) enum Bound<'a> {
    /// One form.
    Form(&'a Syntax),
    /// The parts of a call or of a list after the ones named.
    Items(&'a [Syntax]),
    /// The named parts of a call a struct does not name.
    Terms(Vec<(&'a String, &'a Syntax)>),
    /// Every entry of a set or a map.
    Entries(&'a [(Syntax, Syntax)]),
}

/// The named parts `terms` holds beside the ones the struct `fields`
/// names.
fn others<'a>(
    terms: &'a BTreeMap<String, Syntax>,
    fields: &[(Syntax, Syntax)],
) -> Vec<(&'a String, &'a Syntax)> {
    terms
        .iter()
        .filter(|(label, _)| {
            !fields
                .iter()
                .any(|(key, _)| matches!(key, Syntax::Reference(name) if name == *label))
        })
        .collect()
}

impl Bound<'_> {
    /// The value the engine holds this as.
    pub(super) fn value(&self) -> Result<Value, Error> {
        match self {
            Bound::Form(form) => form.value(),
            Bound::Items(items) => data::list(
                items
                    .iter()
                    .map(Syntax::value)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            Bound::Terms(terms) => data::map(
                terms
                    .iter()
                    .map(|(label, term)| Ok(((*label).clone(), term.value()?)))
                    .collect::<Result<Vec<_>, Error>>()?,
            ),
            // The entries as the value of their node keeps them, in the
            // order of their bytes.
            Bound::Entries(entries) => {
                let node = Syntax::Map(entries.to_vec()).value()?;
                let fields = data::entries(&node)?
                    .ok_or_else(|| Error::Read("a set is kept as no record".into()))?;
                fields
                    .get("entries")
                    .cloned()
                    .ok_or_else(|| Error::Read("a set is kept with no entries".into()))
            }
        }
    }

    fn same(&self, other: &Bound<'_>) -> bool {
        match (self, other) {
            (Bound::Form(a), Bound::Form(b)) => alike(a, b),
            (Bound::Items(a), Bound::Items(b)) => {
                a.len() == b.len() && a.iter().zip(*b).all(|(a, b)| alike(a, b))
            }
            (Bound::Terms(a), Bound::Terms(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.0 == b.0 && alike(a.1, b.1))
            }
            (Bound::Entries(a), Bound::Entries(b)) => same_entries(a, b),
            _ => false,
        }
    }
}

/// One way a form fits a pattern: what each variable took.
pub(super) type Fit<'p, 'a> = Vec<(&'p str, Bound<'a>)>;

/// What `name` took in `fit`.
pub(super) fn taken<'a>(fit: &Fit<'_, 'a>, name: &str) -> Option<Bound<'a>> {
    fit.iter()
        .find(|(held, _)| *held == name)
        .map(|(_, bound)| bound.clone())
}

fn bind<'p, 'a>(fits: Vec<Fit<'p, 'a>>, name: &'p str, bound: Bound<'a>) -> Vec<Fit<'p, 'a>> {
    fits.into_iter()
        .filter_map(|mut fit| match taken(&fit, name) {
            Some(before) => before.same(&bound).then_some(fit),
            None => {
                fit.push((name, bound.clone()));
                Some(fit)
            }
        })
        .collect()
}

/// Whether two constants are one value. Every number is kept in one
/// band, so two numbers of different kinds are told by what they are
/// kept as.
fn same_constant(a: &Value, b: &Value) -> bool {
    let number = |value: &Value| {
        matches!(
            value,
            Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_) | Value::Decimal(_)
        )
    };
    if a == b {
        return true;
    }
    if number(a) && number(b) {
        let kept = |value: &Value| Syntax::Constant(value.clone()).value().ok();
        return matches!((kept(a), kept(b)), (Some(a), Some(b)) if a == b);
    }
    false
}

fn same_entries(a: &[(Syntax, Syntax)], b: &[(Syntax, Syntax)]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut used = vec![false; b.len()];
    a.iter().all(|(key, value)| {
        let found = b
            .iter()
            .enumerate()
            .position(|(at, (other, held))| !used[at] && alike(key, other) && alike(value, held));
        match found {
            Some(at) => {
                used[at] = true;
                true
            }
            None => false,
        }
    })
}

/// Whether two trees are kept as one value: the same but for the order
/// a set's members and a struct's entries were written in.
pub(super) fn alike(a: &Syntax, b: &Syntax) -> bool {
    match (a, b) {
        (Syntax::Application(operator, operand), Syntax::Application(other, held)) => {
            alike(operator, other)
                && operand.items.len() == held.items.len()
                && operand.terms.len() == held.terms.len()
                && operand
                    .items
                    .iter()
                    .zip(&held.items)
                    .all(|(a, b)| alike(a, b))
                && operand
                    .terms
                    .iter()
                    .zip(&held.terms)
                    .all(|(a, b)| a.0 == b.0 && alike(a.1, b.1))
        }
        (Syntax::Variable(a), Syntax::Variable(b)) => a == b,
        (Syntax::Blank, Syntax::Blank) => true,
        (Syntax::Constant(a), Syntax::Constant(b)) => same_constant(a, b),
        (Syntax::Reference(a), Syntax::Reference(b)) => a == b,
        (Syntax::Map(a), Syntax::Map(b)) => same_entries(a, b),
        (Syntax::Tuple(a), Syntax::Tuple(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| alike(a, b))
        }
        _ => false,
    }
}

/// How deep a tree may nest and still be known to be kept: a node is a
/// few composites deep, and a composite nests no deeper than
/// [`MAX_DEPTH`](dialog_corpus::MAX_DEPTH).
const DEEP: usize = 24;

/// Whether `tree` is known to be kept as a value ([`Syntax::value`]
/// gives one): every name is one a symbol keeps, no struct says a key
/// twice and no set a member twice, and it nests no deeper than
/// [`DEEP`]. A tree this does not know to be kept may still be: it is
/// for [`Syntax::value`] to say, with the refusal that names what is
/// wrong.
pub(super) fn valid(tree: &Syntax) -> bool {
    fn known(tree: &Syntax, depth: usize) -> bool {
        if depth > DEEP {
            return false;
        }
        match tree {
            Syntax::Variable(_) | Syntax::Blank => true,
            Syntax::Reference(name) => data::symbol(name).is_ok(),
            Syntax::Constant(value) => match value {
                Value::Composite(_) => false,
                Value::Float(float) => !float.is_nan(),
                _ => true,
            },
            Syntax::Application(operator, operand) => {
                known(operator, depth + 1)
                    && operand
                        .items
                        .iter()
                        .chain(operand.terms.values())
                        .all(|part| known(part, depth + 1))
            }
            Syntax::Tuple(items) => items.iter().all(|item| known(item, depth + 1)),
            Syntax::Map(entries) => {
                entries
                    .iter()
                    .all(|(key, value)| known(key, depth + 1) && known(value, depth + 1))
                    && {
                        let set = select::is_set(tree);
                        !entries.iter().enumerate().any(|(at, (key, value))| {
                            entries[..at].iter().any(|(other, held)| {
                                alike(key, other) && (!set || alike(value, held))
                            })
                        })
                    }
            }
        }
    }
    known(tree, 0)
}

/// Each way `form` fits `pattern`, a call of a word, with none of the
/// named parts `absent`: none where it does not fit.
pub(super) fn fits<'p, 'a>(
    pattern: &'p Syntax,
    absent: &[String],
    form: &'a Syntax,
) -> Vec<Fit<'p, 'a>> {
    let (Syntax::Application(_, said), Syntax::Application(_, held)) = (pattern, form) else {
        return Vec::new();
    };
    if pattern.applies().is_none() || pattern.applies() != form.applies() {
        return Vec::new();
    }
    if absent.iter().any(|key| held.terms.contains_key(key)) {
        return Vec::new();
    }
    operand(said, held, vec![Vec::new()])
}

/// What a call is applied to, against a pattern of it.
fn operand<'p, 'a>(
    said: &'p Parameters,
    held: &'a Parameters,
    mut fits: Vec<Fit<'p, 'a>>,
) -> Vec<Fit<'p, 'a>> {
    if let Some(fields) = struct_call(said) {
        if !held.items.is_empty() {
            return Vec::new();
        }
        for (key, pattern) in fields {
            let Syntax::Reference(key) = key else {
                return Vec::new();
            };
            if key == REST {
                if let Syntax::Variable(name) = pattern {
                    fits = bind(fits, name, Bound::Terms(others(&held.terms, fields)));
                }
                continue;
            }
            let Some(part) = held.terms.get(key) else {
                return Vec::new();
            };
            fits = node(pattern, part, fits);
        }
        return fits;
    }
    if held.terms.len() != said.terms.len() {
        return Vec::new();
    }
    fits = parts(&said.items, &held.items, fits);
    for (label, pattern) in &said.terms {
        let Some(part) = held.terms.get(label) else {
            return Vec::new();
        };
        fits = node(pattern, part, fits);
    }
    fits
}

/// A list of nodes against the patterns of its parts in order.
fn parts<'p, 'a>(
    said: &'p [Syntax],
    held: &'a [Syntax],
    mut fits: Vec<Fit<'p, 'a>>,
) -> Vec<Fit<'p, 'a>> {
    let (before, rest) = match said.iter().position(dots) {
        None => (said, None),
        Some(at) => (&said[..at], Some(said.get(at + 1))),
    };
    match rest {
        None if held.len() != before.len() => return Vec::new(),
        Some(_) if held.len() < before.len() => return Vec::new(),
        _ => {}
    }
    for (pattern, part) in before.iter().zip(held) {
        fits = node(pattern, part, fits);
    }
    if let Some(Some(Syntax::Variable(name))) = rest {
        fits = bind(fits, name, Bound::Items(&held[before.len()..]));
    }
    fits
}

/// A node against a pattern of it.
fn node<'p, 'a>(pattern: &'p Syntax, part: &'a Syntax, fits: Vec<Fit<'p, 'a>>) -> Vec<Fit<'p, 'a>> {
    if fits.is_empty() {
        return fits;
    }
    if fixed(pattern, false) {
        return match alike(pattern, part) {
            true => fits,
            false => Vec::new(),
        };
    }
    match (pattern, part) {
        (Syntax::Variable(name), _) => bind(fits, name, Bound::Form(part)),
        (Syntax::Blank, _) => fits,
        (Syntax::Application(operator, said), Syntax::Application(other, held)) => {
            operand(said, held, node(operator, other, fits))
        }
        (Syntax::Map(said), Syntax::Map(held)) if select::is_set(pattern) => {
            let members: Vec<&Syntax> = said.iter().map(|(_, member)| member).collect();
            let (before, rest) = match members.iter().position(|member| dots(member)) {
                None => (&members[..], None),
                Some(at) => (&members[..at], Some(members.get(at + 1).copied())),
            };
            match (before, rest) {
                ([one], None) => match held.as_slice() {
                    [(_, only)] => member(one, only, fits),
                    _ => Vec::new(),
                },
                ([], Some(rest)) => match rest {
                    Some(Syntax::Variable(name)) => bind(fits, name, Bound::Entries(held)),
                    _ => fits,
                },
                ([one], Some(_)) => held
                    .iter()
                    .flat_map(|(_, each)| member(one, each, fits.clone()))
                    .collect(),
                _ => Vec::new(),
            }
        }
        (Syntax::Map(said), Syntax::Map(held)) => {
            let rest = said.iter().find(|(key, _)| dots(key)).map(|(_, rest)| rest);
            let keyed: Vec<&(Syntax, Syntax)> = said.iter().filter(|(key, _)| !dots(key)).collect();
            match rest {
                None => {
                    if held.len() != keyed.len() {
                        return Vec::new();
                    }
                    let mut used = vec![false; held.len()];
                    let mut fits = fits;
                    for (key, pattern) in keyed {
                        let found = held
                            .iter()
                            .enumerate()
                            .position(|(at, (other, _))| !used[at] && alike(key, other));
                        let Some(at) = found else {
                            return Vec::new();
                        };
                        used[at] = true;
                        fits = node(pattern, &held[at].1, fits);
                    }
                    fits
                }
                Some(rest) if keyed.is_empty() => match rest {
                    Syntax::Variable(name) => bind(fits, name, Bound::Entries(held)),
                    _ => fits,
                },
                Some(_) => {
                    let mut fits = fits;
                    for (key, pattern) in keyed {
                        fits = held
                            .iter()
                            .filter(|(other, _)| alike(key, other))
                            .flat_map(|(_, value)| node(pattern, value, fits.clone()))
                            .collect();
                    }
                    fits
                }
            }
        }
        (Syntax::Tuple(said), Syntax::Tuple(held)) => parts(said, held, fits),
        _ => Vec::new(),
    }
}

/// A member of a set against a pattern of it. A variable and a blank
/// take any member but the blank the empty set is kept with.
fn member<'p, 'a>(
    pattern: &'p Syntax,
    part: &'a Syntax,
    fits: Vec<Fit<'p, 'a>>,
) -> Vec<Fit<'p, 'a>> {
    match pattern {
        Syntax::Variable(_) | Syntax::Blank if *part == Syntax::Blank => Vec::new(),
        Syntax::Variable(name) => bind(fits, name, Bound::Form(part)),
        Syntax::Blank => fits,
        other => node(other, part, fits),
    }
}

/// What a template is given for a variable it names.
pub(super) enum Given<'a> {
    /// A part of the form the rule read, as the pattern took it.
    Part(Bound<'a>),
    /// What the rule's premises bound, as the engine gave it.
    Value(&'a Value),
    /// Nothing: the variable is the expansion's own.
    Own,
}

/// An entry of a set or a map a template builds: a key and a value, or
/// a member that stands where a pair would.
enum Entry {
    Pair(Syntax, Syntax),
    Loose(Syntax),
}

fn unread(what: &str) -> Error {
    Error::Read(format!("a form a rule concluded has no {what}"))
}

/// The set of `members`, each once: a blank is no member of a set that
/// has another, and the set of none is the empty set.
pub(super) fn set(members: Vec<Syntax>) -> Syntax {
    let mut kept: Vec<Syntax> = Vec::with_capacity(members.len());
    for member in members {
        if member != Syntax::Blank && !kept.contains(&member) {
            kept.push(member);
        }
    }
    phase::set(kept)
}

/// A template filled: what [`fill`] is given, and how it reads a value
/// of the engine back into a tree.
pub(super) struct Filling<'a, G, R>
where
    G: Fn(&str) -> Given<'a>,
    R: Fn(&Value) -> Result<Syntax, Error>,
{
    /// What each variable of the template is given.
    pub(super) given: G,
    /// The tree a value keeps.
    pub(super) read: R,
}

impl<'a, G, R> Filling<'a, G, R>
where
    G: Fn(&str) -> Given<'a>,
    R: Fn(&Value) -> Result<Syntax, Error>,
{
    /// The form the template `node` builds: the tree of the value a
    /// lowered template builds ([`Lowering::template`](super::lower)),
    /// as it is read back.
    pub(super) fn fill(&self, node: &Syntax) -> Result<Syntax, Error> {
        if fixed(node, true) {
            return Ok(node.clone());
        }
        match node {
            Syntax::Variable(name) => match (self.given)(name) {
                Given::Part(Bound::Form(form)) => Ok(form.clone()),
                Given::Part(_) => Err(unread("form where one stands")),
                Given::Value(value) => (self.read)(value),
                Given::Own => Ok(Syntax::Variable(tagged(name, ""))),
            },
            Syntax::Application(operator, operand) => {
                let operator = self.fill(operator)?;
                let mut terms = BTreeMap::new();
                let mut named =
                    |label: &str, term: Syntax| match terms.insert(label.to_string(), term) {
                        Some(_) => Err(Error::Read(format!(
                            "a map holds the key {label} more than once"
                        ))),
                        None => Ok(()),
                    };
                let items = match struct_call(operand) {
                    Some(fields) => {
                        for (key, value) in fields {
                            let Syntax::Reference(key) = key else {
                                return Err(unread("name of a named part"));
                            };
                            if key != REST {
                                named(key, self.fill(value)?)?;
                                continue;
                            }
                            let Syntax::Variable(rest) = value else {
                                return Err(unread("terms"));
                            };
                            match (self.given)(rest) {
                                Given::Part(Bound::Terms(held)) => {
                                    for (label, term) in held {
                                        named(label, term.clone())?;
                                    }
                                }
                                Given::Value(value) => {
                                    let held =
                                        data::entries(value)?.ok_or_else(|| unread("terms"))?;
                                    for (label, term) in held.iter() {
                                        named(label, (self.read)(term)?)?;
                                    }
                                }
                                _ => return Err(unread("terms")),
                            }
                        }
                        Vec::new()
                    }
                    None => {
                        for (label, term) in &operand.terms {
                            named(label, self.fill(term)?)?;
                        }
                        self.built(&operand.items)?
                    }
                };
                Ok(Syntax::Application(
                    Box::new(operator),
                    Parameters { items, terms },
                ))
            }
            Syntax::Map(entries) if select::is_set(node) => {
                let members: Vec<&Syntax> = match select::is_empty_set(node) {
                    true => Vec::new(),
                    false => entries.iter().map(|(_, member)| member).collect(),
                };
                let (before, rest) = match members.iter().position(|member| dots(member)) {
                    None => (&members[..], None),
                    Some(at) => (&members[..at], members.get(at + 1).copied()),
                };
                let mut held = Vec::new();
                for member in before {
                    held.push(self.member(member)?);
                }
                if let Some(rest) = rest {
                    self.spliced(rest, &mut held)?;
                }
                Ok(set(held
                    .into_iter()
                    .map(|entry| match entry {
                        Entry::Pair(_, member) | Entry::Loose(member) => member,
                    })
                    .collect()))
            }
            Syntax::Map(entries) => {
                let mut held = Vec::new();
                for (key, value) in entries {
                    if dots(key) {
                        self.spliced(value, &mut held)?;
                        continue;
                    }
                    held.push(Entry::Pair(self.fill(key)?, self.fill(value)?));
                }
                let mut loose = false;
                let pairs: Vec<(Syntax, Syntax)> = held
                    .into_iter()
                    .map(|entry| match entry {
                        Entry::Pair(key, value) => (key, value),
                        Entry::Loose(member) => {
                            loose = true;
                            (Syntax::Reference(String::new()), member)
                        }
                    })
                    .collect();
                let made = Syntax::Map(pairs);
                match loose || select::is_set(&made) {
                    true => {
                        let Syntax::Map(pairs) = made else {
                            unreachable!("made a map");
                        };
                        Ok(set(pairs.into_iter().map(|(_, member)| member).collect()))
                    }
                    false => Ok(made),
                }
            }
            Syntax::Tuple(items) => Ok(Syntax::Tuple(self.built(items)?)),
            Syntax::Blank | Syntax::Reference(_) | Syntax::Constant(_) => Ok(node.clone()),
        }
    }

    /// A member a template writes in a set. What the engine gave for a
    /// variable that is a list of two is a key and a value, as it is
    /// where a set is read back from a value.
    fn member(&self, member: &Syntax) -> Result<Entry, Error> {
        if let Syntax::Variable(name) = member
            && let Given::Value(value) = (self.given)(name)
            && let Some([key, value]) = data::items(value)?.as_deref()
        {
            return Ok(Entry::Pair((self.read)(key)?, (self.read)(value)?));
        }
        Ok(Entry::Loose(self.fill(member)?))
    }

    /// The list of nodes a template's `parts` build, in order, what
    /// follows `...` after them.
    fn built(&self, parts: &[Syntax]) -> Result<Vec<Syntax>, Error> {
        let (before, rest) = match parts.iter().position(dots) {
            None => (parts, None),
            Some(at) => (&parts[..at], parts.get(at + 1)),
        };
        let mut items = Vec::with_capacity(before.len());
        for part in before {
            items.push(self.fill(part)?);
        }
        match rest {
            None => {}
            Some(Syntax::Variable(name)) => match (self.given)(name) {
                Given::Part(Bound::Items(held)) => items.extend(held.iter().cloned()),
                Given::Value(value) => {
                    for item in data::items(value)?.ok_or_else(|| unread("list of parts"))? {
                        items.push((self.read)(&item)?);
                    }
                }
                _ => return Err(unread("list of parts")),
            },
            Some(_) => return Err(unread("list of parts")),
        }
        Ok(items)
    }

    /// The entries the variable after `...` holds, in a set or a map.
    fn spliced(&self, rest: &Syntax, into: &mut Vec<Entry>) -> Result<(), Error> {
        let Syntax::Variable(name) = rest else {
            return Err(unread("entries"));
        };
        match (self.given)(name) {
            Given::Part(Bound::Entries(held)) => into.extend(
                held.iter()
                    .map(|(key, value)| Entry::Pair(key.clone(), value.clone())),
            ),
            Given::Part(Bound::Items(held)) => {
                into.extend(held.iter().map(|item| Entry::Loose(item.clone())));
            }
            Given::Value(value) => {
                for entry in data::items(value)?.ok_or_else(|| unread("entries"))? {
                    into.push(match data::items(&entry)?.as_deref() {
                        Some([key, value]) => Entry::Pair((self.read)(key)?, (self.read)(value)?),
                        _ => Entry::Loose((self.read)(&entry)?),
                    });
                }
            }
            _ => return Err(unread("entries")),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tree(text: &str) -> Syntax {
        Syntax::try_from(&crate::read(text).unwrap()[0]).unwrap()
    }

    /// The pattern a backtick holds, read as its rule would write it.
    fn pattern(text: &str) -> Syntax {
        let quoted = tree(&format!("`{text}"));
        quoted.operand().unwrap().items[0].clone()
    }

    fn forms(fit: &Fit<'_, '_>, name: &str) -> String {
        match taken(fit, name) {
            Some(Bound::Form(form)) => form.to_string(),
            Some(Bound::Items(items)) => items
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" "),
            Some(Bound::Entries(entries)) => entries
                .iter()
                .map(|(_, member)| member.to_string())
                .collect::<Vec<_>>()
                .join(" "),
            Some(Bound::Terms(terms)) => terms
                .iter()
                .map(|(label, term)| format!(":{label} {term}"))
                .collect::<Vec<_>>()
                .join(" "),
            None => "nothing".into(),
        }
    }

    #[test]
    fn it_fits_once_for_each_member_a_pattern_names() {
        let said = pattern("(app/do {:effect #{(assert ?fact) ... ?others} ... ?keys})");
        let form = tree(
            "(app/do {:effect #{(assert (?i :a 1)) (retract (?i :a 2)) (assert (?i :a 3))} \
             :when #{(?i :b 1)}})",
        );
        let fits = fits(&said, &[], &form);
        let mut facts: Vec<String> = fits.iter().map(|fit| forms(fit, "fact")).collect();
        facts.sort();
        assert_eq!(facts, ["(?i :a 1)", "(?i :a 3)"]);
        assert_eq!(forms(&fits[0], "keys"), ":when #{(?i :b 1)}");
    }

    #[test]
    fn it_fits_no_form_of_another_word_or_with_a_part_left_out() {
        let said = pattern("(app/do {:when #{... ?premises} ... ?keys})");
        assert!(fits(&said, &[], &tree("(app/other {:when #{(?i :b 1)}})")).is_empty());
        assert!(
            fits(
                &said,
                &[],
                &tree("(app/do {:effect #{(assert (?i :a 1))}})")
            )
            .is_empty()
        );
        let with = tree("(app/do {:when #{(?i :b 1) (?i :b 2)}})");
        let fit = fits(&said, &[], &with);
        assert_eq!(fit.len(), 1);
        assert_eq!(forms(&fit[0], "premises"), "(?i :b 1) (?i :b 2)");
        // The same pattern with the key taken out takes only a form
        // that leaves the key out.
        let without = pattern("(app/do {... ?keys})");
        let absent = ["when".to_string()];
        assert!(fits(&without, &absent, &with).is_empty());
        assert_eq!(
            fits(&without, &absent, &tree("(app/do {:effect #{}})")).len(),
            1
        );
    }

    #[test]
    fn it_takes_the_parts_in_order_and_the_rest() {
        let said = pattern("(app/derive ?fact ... ?premises)");
        let form = tree("(app/derive (?i :a 1) (?i :b 1) (?i :c 1))");
        let fit = fits(&said, &[], &form);
        assert_eq!(fit.len(), 1);
        assert_eq!(forms(&fit[0], "fact"), "(?i :a 1)");
        assert_eq!(forms(&fit[0], "premises"), "(?i :b 1) (?i :c 1)");
        assert!(fits(&said, &[], &tree("(app/derive)")).is_empty());
        // A call that names no `...` takes exactly its parts, and no
        // named part it does not write.
        let exact = pattern("(app/tag ?t [?x ?y])");
        assert_eq!(fits(&exact, &[], &tree("(app/tag ?i [1 2])")).len(), 1);
        assert!(fits(&exact, &[], &tree("(app/tag ?i [1])")).is_empty());
        assert!(fits(&exact, &[], &tree("(app/tag ?i [1 2] 3)")).is_empty());
        assert!(fits(&exact, &[], &tree("(app/tag ?i [1 2] :more true)")).is_empty());
    }

    #[test]
    fn it_takes_no_blank_for_a_member_and_one_thing_for_one_name() {
        let said = pattern("(app/each #{?fact ... ?others})");
        assert!(fits(&said, &[], &tree("(app/each #{})")).is_empty());
        assert_eq!(fits(&said, &[], &tree("(app/each #{(?i :a 1)})")).len(), 1);
        let twice = pattern("(app/same ?x ?x)");
        assert_eq!(
            fits(&twice, &[], &tree("(app/same #{1 2} #{2 1})")).len(),
            1
        );
        assert!(fits(&twice, &[], &tree("(app/same 1 2)")).is_empty());
        let fixed = pattern("(app/greet :world)");
        assert_eq!(fits(&fixed, &[], &tree("(app/greet :world)")).len(), 1);
        assert!(fits(&fixed, &[], &tree("(app/greet ?p)")).is_empty());
    }

    #[test]
    fn trees_are_alike_where_their_values_are_one() {
        let pairs = [
            ("#{(a 1) (b 2)}", "#{(b 2) (a 1)}"),
            ("(f {:x 1 :y #{2 3}})", "(f {:y #{3 2} :x 1})"),
            ("[1 #{a b}]", "[1 #{b a}]"),
            ("#{1 2}", "#{1 3}"),
            ("[1 2]", "[2 1]"),
            ("(f 1)", "(f 1 2)"),
            ("(f ?x)", "(f ?y)"),
            ("#{}", "#{1}"),
        ];
        for (a, b) in pairs {
            let (a, b) = (tree(a), tree(b));
            assert_eq!(
                alike(&a, &b),
                a.value().unwrap() == b.value().unwrap(),
                "{a} and {b}"
            );
        }
    }

    #[test]
    fn a_tree_known_to_be_kept_is_kept() {
        for text in [
            "(app/do {:effect #{(assert (?i :a 1))} :when #{(?i :b \"t\") (?i :c 1.5)}})",
            "[1 2 #{} {:a 1 :b 2}]",
        ] {
            let tree = tree(text);
            assert!(valid(&tree), "{text}");
            assert!(tree.value().is_ok(), "{text}");
        }
        // A member twice, a key twice and a name too long are for the
        // value to refuse.
        let twice = phase::set(vec![tree("(a 1)"), tree("(a 1)")]);
        assert!(!valid(&twice));
        assert!(twice.value().is_err());
        let again = phase::set(vec![tree("#{1 2}"), tree("#{2 1}")]);
        assert!(!valid(&again));
        assert!(again.value().is_err());
        let key = Syntax::Map(vec![
            (Syntax::Reference("a".into()), tree("1")),
            (Syntax::Reference("a".into()), tree("2")),
        ]);
        assert!(!valid(&key));
        assert!(key.value().is_err());
        let long = Syntax::Reference("x".repeat(400));
        assert!(!valid(&long));
        assert!(long.value().is_err());
    }
}
