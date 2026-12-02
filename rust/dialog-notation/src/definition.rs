//! Definitions: what a concept and a query are kept as.
//!
//! A definition is kept under an entity made of its canonical form, so
//! every spelling of one definition is one entity:
//!
//! - where its own name stands, in its head and wherever it asks for
//!   itself, [`SELF`] stands: a name is where a definition is bound, not
//!   what it is;
//! - its lines, for a concept, and its conditions, for a query, are a
//!   set, whose order says nothing;
//! - a struct's entries are in the order of their keys;
//! - every variable is named `v0`, `v1` and on by the engine's own
//!   labelling of a rule's variables (colour refinement, then
//!   individualisation:
//!   [`labelling`](dialog_query::rule::canonical::labelling)).
//!
//! The description is the comment above a form, and is no part of the
//! form, so it is no part of the entity either.
//!
//! A name a definition asks for, other than its own, is kept as the name
//! it is: what it resolves to is not yet part of the entity.

use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};
use std::str::FromStr;

use base58::ToBase58;
use dialog_corpus::Entity;
use dialog_query::rule::canonical::{Atom, labelling};

use crate::Error;
use crate::data;
use crate::pattern::replaced;
use crate::syntax::{Parameters, Syntax};

/// What stands where a definition's own name would.
pub const SELF: &str = "@";

/// The scheme of a definition's entity.
pub const DEFINITION: &str = "definition";

/// Which kind of thing a definition defines.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind {
    /// A concept or a command: a name applied with labels, standing for
    /// the lines it reads.
    Concept,
    /// A query: a head, and the conditions it answers by.
    Query,
}

impl Kind {
    /// The word the kind is written as, the form that defines it.
    pub fn word(self) -> &'static str {
        match self {
            Kind::Concept => "concept",
            Kind::Query => "query",
        }
    }
}

impl FromStr for Kind {
    type Err = Error;

    fn from_str(word: &str) -> Result<Self, Error> {
        match word {
            "concept" => Ok(Kind::Concept),
            "query" => Ok(Kind::Query),
            other => Err(Error::Refused(format!("{other} defines nothing"))),
        }
    }
}

impl Display for Kind {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.word())
    }
}

/// A definition as it is kept: its kind, its form as written, and the
/// entity made of its canonical form.
///
/// As the engine does with a rule, what is kept is the working spelling,
/// the variables and the name as written, and what is hashed is the
/// canonical spelling: two spellings of one definition are one entity.
#[derive(Clone, Debug, PartialEq)]
pub struct Definition {
    /// `definition:` and the hash of the canonical form.
    pub entity: Entity,
    /// Its kind.
    pub kind: Kind,
    /// The form as written: `(concept HEAD LINE…)` or `(query HEAD
    /// CONDITION…)`.
    pub form: Syntax,
}

impl Definition {
    /// The definition `form` is: a `concept` or a `query` form.
    ///
    /// Refused as [`Error::Refused`] for a form of any other kind, or
    /// one with no head.
    pub fn of(form: &Syntax) -> Result<Self, Error> {
        let canonical = canonical(form)?;
        let kind: Kind = form
            .applies()
            .ok_or_else(|| Error::Refused(format!("{form} defines nothing")))?
            .parse()?;
        let made = data::list([data::text(kind.word()), canonical.value()?])?;
        let entity = Entity::from_str(&format!(
            "{DEFINITION}:{}",
            made.reference().as_bytes().to_base58()
        ))
        .map_err(|error| Error::Refused(format!("not an entity: {error}")))?;
        Ok(Definition {
            entity,
            kind,
            form: form.clone(),
        })
    }

    /// The hash the entity names, as text: what follows its scheme.
    pub fn hash(&self) -> &str {
        self.entity
            .as_str()
            .split_once(':')
            .map_or(self.entity.as_str(), |(_, hash)| hash)
    }
}

/// The canonical form of the definition `form`: its own name [`SELF`],
/// its lines or conditions in the order of their encoding, and its
/// variables named by the labelling.
///
/// Refused as [`Error::Refused`] for a form that is not a `concept` or a
/// `query` form, or one with no head.
pub fn canonical(form: &Syntax) -> Result<Syntax, Error> {
    let refused = || Error::Refused(format!("{form} defines nothing"));
    let kind: Kind = form.applies().ok_or_else(refused)?.parse()?;
    let operand = form.operand().ok_or_else(refused)?;
    let (head, parts) = operand.items.split_first().ok_or_else(refused)?;
    let head_operand = head.operand().ok_or_else(refused)?;
    let name = head.applies().ok_or_else(refused)?;
    let own = |tree: &Syntax| is_own(tree, name, head_operand);
    // The form with its parts taken out is what is fixed: its head and
    // any label the form itself is written with.
    let frame = Syntax::Application(
        Box::new(Syntax::Reference(kind.word().into())),
        Parameters {
            items: vec![selfed(head, &own)],
            terms: operand.terms.clone(),
        },
    );
    let parts: Vec<Syntax> = parts.iter().map(|part| selfed(part, &own)).collect();
    let (mut fixed, set) = canonical_parts(&[frame], &parts)?;
    let mut frame = fixed.pop().ok_or_else(refused)?;
    if let Syntax::Application(_, operand) = &mut frame {
        operand.items.extend(set);
    }
    Ok(frame)
}

/// Whether `tree` asks for the definition whose head applies `name` to
/// `head`: it applies the same name to as many items and the same
/// labels, with the head's constant wherever the head holds one, so it
/// asks for the one binding this definition is.
fn is_own(tree: &Syntax, name: &str, head: &Parameters) -> bool {
    let (Some(applied), Some(operand)) = (tree.applies(), tree.operand()) else {
        return false;
    };
    applied == name
        && operand.items.len() == head.items.len()
        && operand.terms.keys().eq(head.terms.keys())
        && head.terms.iter().all(|(label, term)| {
            !matches!(term, Syntax::Constant(_)) || operand.terms.get(label) == Some(term)
        })
}

/// `tree` made ready to be labelled: every application `own` says asks
/// for the definition itself made an application of [`SELF`], and the
/// key a line over a collection writes in its attribute's name,
/// `xyz.nb/?k`, made a variable of its own.
///
/// What this makes is hashed, never read: a keyed attribute is made the
/// tuple `["keyed" xyz.nb ?k]`, which no written operator is.
fn selfed(tree: &Syntax, own: &impl Fn(&Syntax) -> bool) -> Syntax {
    match tree {
        Syntax::Application(operator, operand) => {
            let operator = if own(tree) {
                Syntax::Reference(SELF.into())
            } else if let Some((domain, key)) = keyed(operator) {
                Syntax::Tuple(vec![
                    Syntax::Constant(data::text("keyed")),
                    Syntax::Reference(domain.into()),
                    Syntax::Variable(key.into()),
                ])
            } else {
                selfed(operator, own)
            };
            Syntax::Application(
                Box::new(operator),
                Parameters {
                    items: operand.items.iter().map(|item| selfed(item, own)).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), selfed(term, own)))
                        .collect(),
                },
            )
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (selfed(key, own), selfed(value, own)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(|item| selfed(item, own)).collect()),
        other => other.clone(),
    }
}

/// The domain and the key variable of a keyed attribute's name,
/// `xyz.nb/?k`.
fn keyed(operator: &Syntax) -> Option<(&str, &str)> {
    let Syntax::Reference(name) = operator else {
        return None;
    };
    let (domain, field) = name.split_once('/')?;
    Some((domain, field.strip_prefix('?')?))
}

/// What hole a variable leaves in a part's shape.
const HOLE: &str = "?";

/// The prefix of a canonical variable's name.
const CANONICAL: &str = "v";

/// The canonical form of a definition's parts: `fixed`, whose order is
/// theirs, and `set`, whose order says nothing. Every variable is
/// renamed by the engine's labelling, and `set` is sorted by encoding.
fn canonical_parts(fixed: &[Syntax], set: &[Syntax]) -> Result<(Vec<Syntax>, Vec<Syntax>), Error> {
    let fixed = &fixed
        .iter()
        .map(ordered)
        .collect::<Result<Vec<_>, Error>>()?;
    let set = &set.iter().map(ordered).collect::<Result<Vec<_>, Error>>()?;
    let mut locals = Vec::new();
    for part in fixed.iter().chain(set) {
        part.variables(&mut locals);
    }
    locals.sort();
    locals.dedup();
    let mut atoms = Vec::with_capacity(fixed.len() + set.len());
    for (index, part) in fixed.iter().enumerate() {
        atoms.push(atom(format!("fixed {index} ").into_bytes(), part)?);
    }
    for part in set {
        atoms.push(atom(b"set ".to_vec(), part)?);
    }
    let spell = |names: &BTreeMap<String, String>| -> Result<Vec<u8>, Error> {
        let mut bytes = Vec::new();
        for part in fixed {
            framed(&mut bytes, encoded(&renamed(part, names))?);
        }
        let mut sorted = set
            .iter()
            .map(|part| encoded(&renamed(part, names)))
            .collect::<Result<Vec<_>, Error>>()?;
        sorted.sort();
        for part in sorted {
            framed(&mut bytes, part);
        }
        Ok(bytes)
    };
    let name = |classes: &[Vec<String>]| -> Result<BTreeMap<String, String>, Error> {
        Ok(classes
            .iter()
            .flatten()
            .enumerate()
            .map(|(index, local)| (local.clone(), format!("{CANONICAL}{index}")))
            .collect())
    };
    let names = labelling(&locals, &atoms, name, spell)?;
    let fixed = fixed.iter().map(|part| renamed(part, &names)).collect();
    let mut keyed = set
        .iter()
        .map(|part| {
            let part = renamed(part, &names);
            Ok((encoded(&part)?, part))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    Ok((fixed, keyed.into_iter().map(|(_, part)| part).collect()))
}

/// `part` as an atom of the labelling: `prefix` and its shape with every
/// variable a hole, and each variable where it stands.
fn atom(mut shape: Vec<u8>, part: &Syntax) -> Result<Atom, Error> {
    shape.extend(encoded(&holed(part))?);
    let mut slots = Vec::new();
    slotted(part, &mut String::new(), &mut slots);
    slots.sort();
    Ok(Atom { shape, slots })
}

/// `part` appended to `bytes`, after its length, so no two lists of
/// parts spell alike.
fn framed(bytes: &mut Vec<u8>, part: Vec<u8>) {
    bytes.extend((part.len() as u64).to_be_bytes());
    bytes.extend(part);
}

/// Every variable of `tree`, each with where it stands, a path from the
/// part's root.
fn slotted(tree: &Syntax, at: &mut String, into: &mut Vec<(String, String)>) {
    let mark = at.len();
    match tree {
        Syntax::Variable(name) => into.push((at.clone(), name.clone())),
        Syntax::Application(operator, operand) => {
            at.push_str(".o");
            slotted(operator, at, into);
            at.truncate(mark);
            for (index, item) in operand.items.iter().enumerate() {
                at.push_str(&format!(".{index}"));
                slotted(item, at, into);
                at.truncate(mark);
            }
            for (label, term) in &operand.terms {
                at.push_str(&format!(".{label}:"));
                slotted(term, at, into);
                at.truncate(mark);
            }
        }
        // A map says the same in any order: an entry is placed by its
        // key's shape.
        Syntax::Map(entries) => {
            for (key, value) in entries {
                let shape = holed(key).to_string();
                at.push_str(&format!(".k[{shape}]"));
                slotted(key, at, into);
                at.truncate(mark);
                at.push_str(&format!(".v[{shape}]"));
                slotted(value, at, into);
                at.truncate(mark);
            }
        }
        Syntax::Tuple(items) => {
            for (index, item) in items.iter().enumerate() {
                at.push_str(&format!(".{index}"));
                slotted(item, at, into);
                at.truncate(mark);
            }
        }
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

/// `tree` with every variable a hole.
fn holed(tree: &Syntax) -> Syntax {
    let mut names = Vec::new();
    tree.variables(&mut names);
    let holes: BTreeMap<String, Syntax> = names
        .into_iter()
        .map(|name| (name, Syntax::Variable(HOLE.into())))
        .collect();
    replaced(tree, &holes)
}

fn encoded(tree: &Syntax) -> Result<Vec<u8>, Error> {
    Ok(tree.value()?.to_bytes())
}

/// `tree` with its variables renamed.
fn renamed(tree: &Syntax, names: &BTreeMap<String, String>) -> Syntax {
    let given: BTreeMap<String, Syntax> = names
        .iter()
        .map(|(from, to)| (from.clone(), Syntax::Variable(to.clone())))
        .collect();
    replaced(tree, &given)
}

/// `tree` with every map's entries in the order of their keys'
/// encoding: a map says the same in any order.
fn ordered(tree: &Syntax) -> Result<Syntax, Error> {
    Ok(match tree {
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(ordered(operator)?),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(ordered)
                    .collect::<Result<_, _>>()?,
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| Ok((label.clone(), ordered(term)?)))
                    .collect::<Result<_, Error>>()?,
            },
        ),
        Syntax::Map(entries) => {
            let mut keyed = entries
                .iter()
                .map(|(key, value)| Ok((encoded(&holed(key))?, ordered(key)?, ordered(value)?)))
                .collect::<Result<Vec<_>, Error>>()?;
            keyed.sort_by(|a, b| a.0.cmp(&b.0));
            Syntax::Map(
                keyed
                    .into_iter()
                    .map(|(_, key, value)| (key, value))
                    .collect(),
            )
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(ordered).collect::<Result<_, _>>()?),
        other => other.clone(),
    })
}
