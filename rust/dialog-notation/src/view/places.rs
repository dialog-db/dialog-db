//! Where a view's chains stand in its markup, renderer-neutral: for each
//! chain and level of a [`Shaped`], the place of the template its rows
//! are, where that place stands, the markup of one row and where each
//! of the row's holes lands.
//!
//! A repeat is a place whose instances are rows of a level: the root,
//! and each place told apart by a key. A place told apart by nothing is
//! static markup in the row of the repeat above it. A counted place is
//! no repeat: its count is a hole of the place that shows it.
//!
//! The chains are laid out as [`mount`](super::mount) reads them: the
//! repeats down one line of the template, first child first, are one
//! chain; a second repeat under one row is a chain of its own that hangs
//! from the first and shares its leading levels. Each repeat is one
//! chain's level, in the chain that owns that level, so a step of a
//! mount's key path, its chain and its depth, names one repeat.
//!
//! A chain's name is the view's name and the chain's index, `todo/apart#1`,
//! until the engine names its subscription by the hash of its query.
//!
//! An applier walks this and the edits a [`Mount`](super::mount::Mount)
//! makes; it needs no knowledge of the markup's language beyond elements,
//! text and attributes.

use std::collections::BTreeMap;

use thiserror::Error;

use super::mount::{Chain, ChainId};
use super::policy::{Policies, UI};
use super::shape::{Shaped, unrepeated};
use super::{Attribute, Element, Input, Node, Piece, template};
use crate::syntax::Syntax;

/// Where a hole of a row lands in an element of the row's markup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Lands {
    /// The element's child at this index, as text.
    Text(usize),
    /// The value of this attribute.
    Attribute(String),
    /// A part of this attribute, the parts joined in order.
    Part {
        /// The attribute.
        attribute: String,
        /// The part's index.
        index: usize,
    },
    /// The value of this property of its style, whole or a part of it.
    Style(String),
    /// A field of the command an event of the element posts.
    Event {
        /// The event's type, `change` for `:on/change`.
        kind: String,
        /// The command's field.
        field: String,
    },
}

/// A hole of a row: the field of the row it shows and where it lands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hole {
    /// The row's field, its variable.
    pub field: String,
    /// The element it lands in: the index of each child taken from the
    /// row's element down to it, empty for the row's element.
    pub element: Vec<usize>,
    /// Where in that element.
    pub lands: Lands,
}

/// A repeat: the place one level of a chain's rows stand at.
#[derive(Clone, Debug, PartialEq)]
pub struct Repeat {
    /// The place, by its index among the plan's places.
    pub place: usize,
    /// The repeat whose rows it stands in, by its chain and level;
    /// `None` for the view's root.
    pub within: Option<(ChainId, usize)>,
    /// The element its rows are children of: the index of each child
    /// taken from the element of the row it stands in down to it. Empty
    /// for that element itself, and for the root.
    pub at: Vec<usize>,
    /// Its rows' index among that element's children, which they stand
    /// at together, in key order. The root's is 0.
    pub slot: usize,
    /// The markup of one row, as the template writes it. Each hole is
    /// a variable at its [`Hole`]; a child a nested repeat stands at is
    /// drawn by that repeat's rows, not from here.
    pub markup: Element,
    /// The holes of one row, in the order the markup holds them.
    pub holes: Vec<Hole>,
    /// The repeats whose rows stand in one of its rows, in the order of
    /// the markup.
    pub nested: Vec<(ChainId, usize)>,
}

/// A plan with a repeat the mapping cannot place.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum PlaceError {
    /// No element of the template stands where the place says it does.
    #[error("place {place} at {path:?} names no element of the template")]
    Unplaced {
        /// The place, by its index among the plan's places.
        place: usize,
        /// The path it gives.
        path: Vec<usize>,
    },
    /// The place's parent is no place of the plan, or stands below it.
    ///
    /// A guard against the crate's own bug, never an author's input. The
    /// shape counts its repeats in the order the markup writes them and
    /// gives each the innermost repeat written around it as its parent;
    /// [`Places::shaped`] counts them in the same order and gives a
    /// repeat a place only along the elements of its parent's row, each
    /// child element one index deeper. So a nested repeat's place is its
    /// parent's and at least one index more, except where the parent's
    /// row is the repeat itself, `... (distinct ... (distinct [:b ?t]))`, which the shape
    /// refuses before (`ShapeError::Malformed`, and `ShapeError::Unread`
    /// for `... (distinct [... (distinct [:b ?t])])`). The check lays every page out, so
    /// a bug here shows at check as `ShapeError::Unlowered`.
    #[error("place {place} stands under no place of the plan above it")]
    Hanging {
        /// The place, by its index among the plan's places.
        place: usize,
    },
    /// A shape whose value is no markup, `{:html [:ul …]}`.
    #[error("{0} is kept as a shape whose value is no markup, `{{:html [:ul …]}}`")]
    Unshaped(String),
    /// A shape's markup that the renderer's policy refuses.
    #[error("{0}")]
    Template(String),
}

/// A view's repeats, each by its chain and level, and its chains as a
/// mount takes them.
#[derive(Clone, Debug, PartialEq)]
pub struct Places {
    chains: Vec<Chain>,
    repeats: BTreeMap<(ChainId, usize), Repeat>,
}

impl Places {
    /// The places of a shape whose value is markup, `{:html [:ul ...
    /// (distinct [:li ?title])]}`: the root's markup is the element
    /// under `:html`, and each repeat in it is the place its row's
    /// element stands at, read under the policy of [`UI`] in `policies`.
    pub fn shaped(shaped: &Shaped, policies: &Policies) -> Result<Self, PlaceError> {
        let Syntax::Map(entries) = &shaped.value else {
            return Err(PlaceError::Unshaped(shaped.name.clone()));
        };
        // Where each part's row element stands in the template, counted
        // as the shape counts its repeats.
        let mut paths: Vec<Option<Vec<usize>>> = vec![None; shaped.parts.len()];
        paths[0] = Some(Vec::new());
        let mut count = 1;
        let mut markup = None;
        for (key, value) in entries {
            let html = matches!(key, Syntax::Reference(name) if name == "html");
            if html {
                markup = Some(value);
            }
            locate(
                value,
                html.then(Vec::new),
                &mut count,
                &mut paths,
                &mut Vec::new(),
            );
        }
        let markup = markup.ok_or_else(|| PlaceError::Unshaped(shaped.name.clone()))?;
        let template = template(&unrepeated(markup), UI, policies)
            .map_err(|error| PlaceError::Template(error.to_string()))?;
        let owners = shaped.owners();
        let path = |part: usize| {
            paths[part].clone().ok_or_else(|| PlaceError::Unplaced {
                place: part,
                path: Vec::new(),
            })
        };
        let mut repeats = BTreeMap::new();
        for (part, shape) in shaped.parts.iter().enumerate() {
            // A gathered part's rows stand nowhere: the row above holds
            // what it gathers as a hole.
            if shape.gather.is_some() {
                continue;
            }
            let at_path = path(part)?;
            let markup = element_at(&template, &at_path)
                .ok_or_else(|| PlaceError::Unplaced {
                    place: part,
                    path: at_path.clone(),
                })?
                .clone();
            let (within, at, slot) = match shape.parent {
                None => (None, Vec::new(), 0),
                Some(parent) => {
                    let above = path(parent)?;
                    let below = at_path
                        .strip_prefix(above.as_slice())
                        .and_then(<[usize]>::split_last)
                        .ok_or(PlaceError::Hanging { place: part })?;
                    (Some(owners[parent].clone()), below.1.to_vec(), *below.0)
                }
            };
            let cut = shape
                .children
                .iter()
                .filter(|child| shaped.parts[**child].gather.is_none())
                .map(|child| {
                    let inner = path(*child)?;
                    inner
                        .strip_prefix(at_path.as_slice())
                        .map(<[usize]>::to_vec)
                        .ok_or(PlaceError::Hanging { place: *child })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut holes = Vec::new();
            collect(&markup, &mut Vec::new(), &cut, &mut holes);
            repeats.insert(
                owners[part].clone(),
                Repeat {
                    place: part,
                    within,
                    at,
                    slot,
                    markup,
                    holes,
                    nested: shape
                        .children
                        .iter()
                        .filter(|child| shaped.parts[**child].gather.is_none())
                        .map(|child| owners[*child].clone())
                        .collect(),
                },
            );
        }
        Ok(Self {
            chains: shaped.chains(),
            repeats,
        })
    }

    /// The repeat, as the value writes it, of the part `place` of
    /// `shaped`, counted as [`Places::shaped`] counts them; `None` for
    /// the root.
    pub(crate) fn repeat(shaped: &Shaped, place: usize) -> Option<Syntax> {
        let Syntax::Map(entries) = &shaped.value else {
            return None;
        };
        let mut paths: Vec<Option<Vec<usize>>> = vec![None; shaped.parts.len()];
        let mut forms = vec![None; shaped.parts.len()];
        let mut count = 1;
        for (_, value) in entries {
            locate(value, None, &mut count, &mut paths, &mut forms);
        }
        forms.get(place).cloned().flatten()
    }

    /// The chains, each after the one it hangs from: what
    /// [`Mount::new`](super::mount::Mount::new) takes.
    pub fn chains(&self) -> &[Chain] {
        &self.chains
    }

    /// The repeat of a chain's level, where the chain owns that level.
    pub fn get(&self, chain: &str, level: usize) -> Option<&Repeat> {
        self.repeats.get(&(chain.to_string(), level))
    }

    /// Every repeat, by its chain and level.
    pub fn iter(&self) -> impl Iterator<Item = (&(ChainId, usize), &Repeat)> {
        self.repeats.iter()
    }
}

/// Put in `paths` where the row element of each repeat in `tree` stands
/// in the template, `element` the path of `tree` there where it is an
/// element of the markup; the repeats counted from `count` in the order
/// a [`Shaped`] counts its parts.
fn locate(
    tree: &Syntax,
    element: Option<Vec<usize>>,
    count: &mut usize,
    paths: &mut Vec<Option<Vec<usize>>>,
    forms: &mut Vec<Option<Syntax>>,
) {
    match tree {
        // What a row gathers is a part with no place: a hole of its row.
        _ if super::shape::spread::Gather::of(tree).is_some() => {
            if let Some(form) = forms.get_mut(*count) {
                *form = Some(tree.clone());
            }
            *count += 1;
        }
        Syntax::Application(_, operand) if super::shape::spread::is_rows(tree) => {
            if let Some(path) = paths.get_mut(*count) {
                *path = element.clone();
            }
            if let Some(form) = forms.get_mut(*count) {
                *form = Some(tree.clone());
            }
            *count += 1;
            match operand.items.first() {
                Some(row) => locate(row, element, count, paths, forms),
                None => operand
                    .terms
                    .iter()
                    .filter(|(term, _)| *term != "key" && *term != "by")
                    .for_each(|(_, value)| locate(value, None, count, paths, forms)),
            }
        }
        Syntax::Application(_, operand) => {
            let mut names = Vec::new();
            tree.variables(&mut names);
            if !names.is_empty() {
                operand
                    .items
                    .iter()
                    .chain(operand.terms.values())
                    .for_each(|item| locate(item, None, count, paths, forms));
            }
        }
        Syntax::Map(entries) => entries
            .iter()
            .for_each(|(_, value)| locate(value, None, count, paths, forms)),
        Syntax::Tuple(items) => {
            let start = match items.get(1) {
                Some(Syntax::Map(_)) => 2,
                _ => 1,
            };
            for (index, item) in items.iter().enumerate() {
                let child = element
                    .as_ref()
                    .filter(|_| index >= start)
                    .map(|path| [path.as_slice(), &[index - start]].concat());
                locate(item, child, count, paths, forms);
            }
        }
        _ => {}
    }
}

/// The element at a path of the template.
fn element_at<'a>(node: &'a Node, path: &[usize]) -> Option<&'a Element> {
    let Node::Element(element) = node else {
        return None;
    };
    match path.split_first() {
        None => Some(element),
        Some((index, rest)) => element_at(element.children.get(*index)?, rest),
    }
}

/// The holes of an element and the elements in it, but for those at a
/// path in `cut`.
fn collect(element: &Element, path: &mut Vec<usize>, cut: &[Vec<usize>], into: &mut Vec<Hole>) {
    let mut hole = |field: &str, lands: Lands| {
        into.push(Hole {
            field: field.to_string(),
            element: path.clone(),
            lands,
        });
    };
    for (name, attribute) in &element.attributes {
        match attribute.shown() {
            Attribute::Variable(field) => hole(field, Lands::Attribute(name.clone())),
            Attribute::Parts(parts) => {
                for (index, piece) in parts.iter().enumerate() {
                    if let Piece::Variable(field) = piece {
                        hole(
                            field,
                            Lands::Part {
                                attribute: name.clone(),
                                index,
                            },
                        );
                    }
                }
            }
            Attribute::Style(properties) => {
                for (property, value) in properties {
                    for field in value.variables() {
                        hole(field, Lands::Style(property.clone()));
                    }
                }
            }
            _ => {}
        }
    }
    for event in &element.events {
        for (name, input) in &event.fields {
            if let Input::Variable(field) = input {
                hole(
                    field,
                    Lands::Event {
                        kind: event.kind.clone(),
                        field: name.clone(),
                    },
                );
            }
        }
    }
    for (index, child) in element.children.iter().enumerate() {
        if let Node::Variable(field) = child {
            hole(field, Lands::Text(index));
        }
    }
    for (index, child) in element.children.iter().enumerate() {
        path.push(index);
        if let Node::Element(child) = child
            && !cut.contains(path)
        {
            collect(child, path, cut, into);
        }
        path.pop();
    }
}
