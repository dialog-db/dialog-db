//! Definitions: what a concept and a query are kept as.
//!
//! A definition is kept under an entity made of its canonical form, so
//! every spelling of one definition is one entity:
//!
//! - where its own name stands, in its head and wherever it asks for
//!   itself, [`SELF`] stands: a name is where a definition is bound, not
//!   what it is;
//! - its head's labels are naming too, as a rule's head fields are: each
//!   is made `#0`, `#1` and on in the order of what it holds, and so is
//!   each label wherever the definition asks for itself. A label the
//!   notation reads is kept: `is:`, what a query answers, and
//!   `display:`, which named the renderer a query view was for and is
//!   kept so that a definition stored with it keeps its entity;
//! - its lines, for a concept, and its conditions, for a query, are a
//!   set, whose order says nothing;
//! - a head parameter its body's equalities tie to a constant, directly
//!   or through a chain, is that head constant, and the equalities are
//!   left out, as they are of the rule or query it compiles to (the
//!   expander's closure, `expand/closure.rs`);
//! - a struct's entries are in the order of their keys, and a map's
//!   entries whose keys are variables in the order of what they hold;
//! - every variable is named `v0`, `v1` and on by the engine's own
//!   labelling of a rule's variables (colour refinement, then
//!   individualisation:
//!   [`labelling`](dialog_query::rule::canonical::labelling)).
//!
//! The description is the comment above a form, and is no part of the
//! form, so it is no part of the entity either.
//!
//! A name a definition asks for, other than its own, is kept as the name
//! it is, with the labels it is asked with: what it resolves to is not
//! yet part of the entity, so neither is which of its fields a label
//! names.
//!
//! Where one variable or one constant stands under two of a head's
//! labels, and the definition asks for itself with something else under
//! one of them, which label is `#0` follows the labels' spelling: the
//! two spellings that swap those labels are two entities.

use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};
use std::iter;
use std::str::FromStr;

use base58::ToBase58;
use dialog_corpus::Entity;
use dialog_query::rule::canonical::{Atom, SEARCH_BOUND, labelling};

use crate::Error;
use crate::data;
use crate::expand::closure::closed_definition;
use crate::pattern::replaced;
use crate::syntax::{Parameters, Signature, Syntax};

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
    /// What it is bound under: its name, its kind, its parameter names
    /// and its head's constants, taken of the same closure of its
    /// equalities its entity is hashed from ([`signed`]).
    pub signature: Signature,
}

impl Definition {
    /// The definition `form` is: a `concept` or a `query` form.
    ///
    /// Refused as [`Error::Refused`] for a form of any other kind, or
    /// one with no head.
    pub fn of(form: &Syntax) -> Result<Self, Error> {
        let (closed, signature) = signed(form)?;
        let canonical = canonical_closed(&closed)?;
        let signature =
            signature.ok_or_else(|| Error::Refused(format!("{form} defines nothing")))?;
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
            signature,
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

/// The canonical form of the definition `form`: its equalities closed
/// into its head, its own name [`SELF`], its head's labels positional,
/// its lines or conditions in the order of their encoding, and its
/// variables named by the labelling.
///
/// Refused as [`Error::Refused`] for a form that is not a `concept` or a
/// `query` form, or one with no head, and for one whose equalities tie a
/// variable to two constants.
pub fn canonical(form: &Syntax) -> Result<Syntax, Error> {
    canonical_closed(&signed(form)?.0)
}

/// The definition `form`, a `(concept …)`, `(query …)` or `(rule …)`
/// form, closed over its body's equalities, and its signature: what it
/// is bound under, taken of the closed head. A head parameter the
/// equalities tie to a constant, directly or through a chain, is that
/// head constant, in the closed form and so in the signature, as it is
/// for the rule or query compiled from the definition: the expander's
/// own closure decides it, and the expander keeps a query under the
/// signature this gives. Its entity is hashed from the same closed form,
/// so a definition's entity and its signature never disagree.
///
/// The signature is `None` for a form with no head, or a head that
/// applies no name, which nothing is bound under. Refused as
/// [`Error::Refused`] for a form that is no application of a word, and
/// for one whose equalities tie a variable to two constants.
pub fn signed(form: &Syntax) -> Result<(Syntax, Option<Signature>), Error> {
    let subject = form
        .applies()
        .ok_or_else(|| Error::Refused(format!("{form} defines nothing")))?
        .to_string();
    let closed = closed_definition(form)?;
    let signature = closed
        .operand()
        .and_then(|operand| operand.items.first())
        .and_then(|head| Signature::of(head, &subject));
    Ok((closed, signature))
}

/// The canonical form of a definition already closed over its
/// equalities ([`signed`]).
fn canonical_closed(form: &Syntax) -> Result<Syntax, Error> {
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
    let (mut frame, set) = canonical_parts(&frame, &parts)?;
    if let Syntax::Application(_, operand) = &mut frame {
        operand.items.extend(set);
    }
    Ok(frame)
}

/// Whether a head's `label` says what a definition is rather than names
/// one of its fields: `is:`, what a query answers, and `display:`, which
/// named the renderer of the retired query view. It is still read so, so
/// that a definition stored with it keeps the entity it was stored under.
fn read(label: &str) -> bool {
    matches!(label, "is" | "display")
}

/// The positional label each naming label of `head` is made under
/// `names`: `#0`, `#1` and on, in the order of the encoding of what each
/// holds, renamed.
fn positions(
    head: &Parameters,
    names: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>, Error> {
    let mut held = head
        .terms
        .iter()
        .filter(|(label, _)| !read(label))
        .map(|(label, term)| Ok((encoded(&renamed(term, names))?, label)))
        .collect::<Result<Vec<_>, Error>>()?;
    held.sort();
    Ok(held
        .into_iter()
        .enumerate()
        .map(|(index, (_, label))| (label.clone(), format!("#{index}")))
        .collect())
}

/// `tree` with the labels of every application of [`SELF`] made the
/// positions `labels` gives.
fn positional(tree: &Syntax, labels: &BTreeMap<String, String>) -> Syntax {
    match tree {
        Syntax::Application(operator, operand) => {
            let own = matches!(&**operator, Syntax::Reference(name) if name == SELF);
            Syntax::Application(
                Box::new(positional(operator, labels)),
                Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(|item| positional(item, labels))
                        .collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| {
                            let label = match labels.get(label) {
                                Some(position) if own => position.clone(),
                                _ => label.clone(),
                            };
                            (label, positional(term, labels))
                        })
                        .collect(),
                },
            )
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (positional(key, labels), positional(value, labels)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| positional(item, labels)).collect())
        }
        other => other.clone(),
    }
}

/// `tree` with no naming label: every application of [`SELF`] holds
/// what its naming labels held as one more item, a tuple in the order of
/// their shapes. What the labelling sees of a part's shape.
fn unlabelled(tree: &Syntax) -> Result<Syntax, Error> {
    Ok(match tree {
        Syntax::Application(operator, operand) => {
            let own = matches!(&**operator, Syntax::Reference(name) if name == SELF);
            let mut items = operand
                .items
                .iter()
                .map(unlabelled)
                .collect::<Result<Vec<_>, Error>>()?;
            let mut terms = BTreeMap::new();
            let mut held = Vec::new();
            for (label, term) in &operand.terms {
                let term = unlabelled(term)?;
                if own && !read(label) {
                    held.push((encoded(&holed(&term))?, term));
                } else {
                    terms.insert(label.clone(), term);
                }
            }
            if own {
                held.sort_by(|a, b| a.0.cmp(&b.0));
                items.push(Syntax::Tuple(
                    held.into_iter().map(|(_, term)| term).collect(),
                ));
            }
            Syntax::Application(Box::new(unlabelled(operator)?), Parameters { items, terms })
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| Ok((unlabelled(key)?, unlabelled(value)?)))
                .collect::<Result<_, Error>>()?,
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(unlabelled).collect::<Result<_, _>>()?)
        }
        other => other.clone(),
    })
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

/// The canonical form of a definition's parts: `frame`, its kind and
/// its head, and `set`, whose order says nothing. Every variable is
/// renamed by the engine's labelling, the head's naming labels are made
/// positional, and `set` is sorted by encoding.
fn canonical_parts(frame: &Syntax, set: &[Syntax]) -> Result<(Syntax, Vec<Syntax>), Error> {
    let frame = &ordered(frame)?;
    let set = &set.iter().map(ordered).collect::<Result<Vec<_>, Error>>()?;
    let head = frame
        .operand()
        .and_then(|operand| operand.items.first())
        .and_then(Syntax::operand)
        .ok_or_else(|| Error::Refused(format!("{frame} has no head")))?;
    let mut locals = Vec::new();
    for part in iter::once(frame).chain(set) {
        part.variables(&mut locals);
    }
    locals.sort();
    locals.dedup();
    let mut atoms = Vec::with_capacity(1 + set.len());
    atoms.push(atom(b"frame ".to_vec(), frame)?);
    for part in set {
        atoms.push(atom(b"set ".to_vec(), part)?);
    }
    let spelled =
        |part: &Syntax, names: &BTreeMap<String, String>, labels: &BTreeMap<String, String>| {
            settled(&positional(&renamed(part, names), labels))
        };
    let spell = |names: &BTreeMap<String, String>| -> Result<Vec<u8>, Error> {
        let labels = positions(head, names)?;
        let mut bytes = Vec::new();
        framed(&mut bytes, encoded(&spelled(frame, names, &labels)?)?);
        let mut sorted = set
            .iter()
            .map(|part| encoded(&spelled(part, names, &labels)?))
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
    // The engine gives no labelling where its search would visit more
    // than its bound of spellings: the best one visited would depend on
    // the names the author gave, and no canonical form is.
    let names = labelling(&locals, &atoms, name, spell)?.ok_or_else(|| {
        Error::Unsupported(format!(
            "{frame} has variables so alike that naming them canonically would try more than \
             {SEARCH_BOUND} spellings, so it has no canonical form: tell its variables apart"
        ))
    })?;
    let labels = positions(head, &names)?;
    let mut keyed = set
        .iter()
        .map(|part| {
            let part = spelled(part, &names, &labels)?;
            Ok((encoded(&part)?, part))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    Ok((
        spelled(frame, &names, &labels)?,
        keyed.into_iter().map(|(_, part)| part).collect(),
    ))
}

/// `part` as an atom of the labelling: `prefix` and its shape with every
/// variable a hole, and each variable where it stands.
fn atom(mut shape: Vec<u8>, part: &Syntax) -> Result<Atom, Error> {
    shape.extend(encoded(&shaped(&unlabelled(part)?)?)?);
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
            let own = matches!(&**operator, Syntax::Reference(name) if name == SELF);
            at.push_str(".o");
            slotted(operator, at, into);
            at.truncate(mark);
            for (index, item) in operand.items.iter().enumerate() {
                at.push_str(&format!(".{index}"));
                slotted(item, at, into);
                at.truncate(mark);
            }
            for (label, term) in &operand.terms {
                // A naming label is placed by what it holds, as a map's
                // entry is by its key.
                if own && !read(label) {
                    at.push_str(&format!(".f[{}]", holed(term)));
                } else {
                    at.push_str(&format!(".{label}:"));
                }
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
            // Keys whose shapes are alike, variables, are ordered by what
            // they hold.
            let mut keyed = entries
                .iter()
                .map(|(key, value)| {
                    let (key, value) = (ordered(key)?, ordered(value)?);
                    let place = (encoded(&shaped(&key)?)?, encoded(&shaped(&value)?)?);
                    Ok((place, key, value))
                })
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

/// `tree` with every variable a hole and every map made the tuple of its
/// entries, in the order of their encoding, behind a `"map"` mark. What
/// the labelling sees of a part's shape: a map of two variable keys holds
/// one hole twice, which no map can, and whose entry is which says
/// nothing.
///
/// What this makes is hashed, never read.
fn shaped(tree: &Syntax) -> Result<Syntax, Error> {
    fn entries(tree: &Syntax) -> Result<Syntax, Error> {
        Ok(match tree {
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(entries(operator)?),
                Parameters {
                    items: operand
                        .items
                        .iter()
                        .map(entries)
                        .collect::<Result<_, _>>()?,
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| Ok((label.clone(), entries(term)?)))
                        .collect::<Result<_, Error>>()?,
                },
            ),
            Syntax::Map(pairs) => {
                let mut pairs = pairs
                    .iter()
                    .map(|(key, value)| {
                        let pair = Syntax::Tuple(vec![entries(key)?, entries(value)?]);
                        Ok((encoded(&pair)?, pair))
                    })
                    .collect::<Result<Vec<_>, Error>>()?;
                pairs.sort_by(|a, b| a.0.cmp(&b.0));
                Syntax::Tuple(
                    iter::once(Syntax::Constant(data::text("map")))
                        .chain(pairs.into_iter().map(|(_, pair)| pair))
                        .collect(),
                )
            }
            Syntax::Tuple(items) => {
                Syntax::Tuple(items.iter().map(entries).collect::<Result<_, _>>()?)
            }
            other => other.clone(),
        })
    }
    entries(&holed(tree))
}

/// `tree`, its variables named, with every map's entries ordered by the
/// shape of the key, then by the key and what it holds as named: the
/// order a map of variable keys is written in says nothing either.
fn settled(tree: &Syntax) -> Result<Syntax, Error> {
    Ok(match tree {
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(settled(operator)?),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(settled)
                    .collect::<Result<_, _>>()?,
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| Ok((label.clone(), settled(term)?)))
                    .collect::<Result<_, Error>>()?,
            },
        ),
        Syntax::Map(entries) => {
            let mut keyed = entries
                .iter()
                .map(|(key, value)| {
                    let (key, value) = (settled(key)?, settled(value)?);
                    let place = (encoded(&shaped(&key)?)?, encoded(&key)?, encoded(&value)?);
                    Ok((place, key, value))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            keyed.sort_by(|a, b| a.0.cmp(&b.0));
            Syntax::Map(
                keyed
                    .into_iter()
                    .map(|(_, key, value)| (key, value))
                    .collect(),
            )
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(settled).collect::<Result<_, _>>()?),
        other => other.clone(),
    })
}
