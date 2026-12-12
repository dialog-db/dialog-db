//! Where a view's chains stand in its markup, renderer-neutral: for each
//! chain and level of a [`Plan`], the place of the template its rows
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
use super::plan::{Place, Placed, Plan};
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
    displays: std::collections::BTreeSet<String>,
}

impl Places {
    /// The places of a plan's chains.
    pub fn of(plan: &Plan) -> Result<Self, PlaceError> {
        let elements = &plan.elements;
        // The repeat each place is, by its index among the repeats,
        // and for each repeat: its chain and level, whether a repeat
        // under it continues its chain.
        let mut repeat_of: Vec<Option<usize>> = vec![None; elements.len()];
        let mut found: Vec<(usize, usize, usize)> = Vec::new();
        let mut extended: Vec<bool> = Vec::new();
        let mut chains: Vec<Chain> = Vec::new();
        for (index, place) in elements.iter().enumerate() {
            if !repeats(index, place) {
                continue;
            }
            let (chain, level) = match ancestor(elements, &repeat_of, index)? {
                None => {
                    chains.push(Chain {
                        id: format!("{}#0", plan.name),
                        parent: None,
                        shared: 0,
                        order: Vec::new(),
                    });
                    (0, 0)
                }
                Some(above) => {
                    let (chain, level, _) = found[above];
                    if extended[above] {
                        let id = format!("{}#{}", plan.name, chains.len());
                        chains.push(Chain {
                            id,
                            parent: Some(chains[chain].id.clone()),
                            shared: level + 1,
                            order: Vec::new(),
                        });
                        (chains.len() - 1, level + 1)
                    } else {
                        extended[above] = true;
                        (chain, level + 1)
                    }
                }
            };
            repeat_of[index] = Some(found.len());
            found.push((chain, level, index));
            extended.push(false);
        }

        let name = |at: usize| {
            let (chain, level, _) = found[at];
            (chains[chain].id.clone(), level)
        };
        let mut repeats = BTreeMap::new();
        for (at, (_, _, index)) in found.iter().enumerate() {
            let place = &elements[*index];
            let markup = element_at(&plan.template, &place.path)
                .ok_or_else(|| unplaced(*index, place))?
                .clone();
            let above = ancestor(elements, &repeat_of, *index)?;
            let (within, at_path, slot) = match above {
                None => (None, Vec::new(), 0),
                Some(above) => {
                    let start = &elements[found[above].2].path;
                    let below = place
                        .path
                        .strip_prefix(start.as_slice())
                        .ok_or_else(|| unplaced(*index, place))?;
                    let (slot, at_path) =
                        below.split_last().ok_or_else(|| unplaced(*index, place))?;
                    (Some(name(above)), at_path.to_vec(), *slot)
                }
            };
            // The repeats under this one stand where its holes do not.
            let under: Vec<usize> = found
                .iter()
                .enumerate()
                .filter(|(_, (_, _, other))| {
                    ancestor(elements, &repeat_of, *other).ok().flatten() == Some(at)
                })
                .map(|(nested, _)| nested)
                .collect();
            let cut = under
                .iter()
                .map(|nested| {
                    let inner = &elements[found[*nested].2];
                    inner
                        .path
                        .strip_prefix(place.path.as_slice())
                        .map(<[usize]>::to_vec)
                        .ok_or_else(|| unplaced(found[*nested].2, inner))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let mut holes = Vec::new();
            collect(&markup, &mut Vec::new(), &cut, &mut holes);
            repeats.insert(
                name(at),
                Repeat {
                    place: *index,
                    within,
                    at: at_path,
                    slot,
                    markup,
                    holes,
                    nested: under.into_iter().map(name).collect(),
                },
            );
        }
        Ok(Self {
            chains,
            repeats,
            displays: plan.displays.clone(),
        })
    }

    /// The places of a shape whose value is markup, `{:html [:ul (...
    /// [:li ?title] key: ?item)]}`: the root's markup is the element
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
            locate(value, html.then(Vec::new), &mut count, &mut paths);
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
                        .map(|child| owners[*child].clone())
                        .collect(),
                },
            );
        }
        Ok(Self {
            chains: shaped.chains(),
            repeats,
            displays: std::collections::BTreeSet::from([UI.to_string()]),
        })
    }

    /// The displays the plan's templates were read under, each by its
    /// renderer's policy ([`Plan::displays`](crate::Plan)): a renderer
    /// draws only places whose every template its own policy read.
    pub fn displays(&self) -> &std::collections::BTreeSet<String> {
        &self.displays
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
) {
    match tree {
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST) =>
        {
            if let Some(path) = paths.get_mut(*count) {
                *path = element.clone();
            }
            *count += 1;
            match operand.items.first() {
                Some(row) => locate(row, element, count, paths),
                None => operand
                    .terms
                    .iter()
                    .filter(|(term, _)| *term != "key" && *term != "by")
                    .for_each(|(_, value)| locate(value, None, count, paths)),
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
                    .for_each(|item| locate(item, None, count, paths));
            }
        }
        Syntax::Map(entries) => entries
            .iter()
            .for_each(|(_, value)| locate(value, None, count, paths)),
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
                locate(item, child, count, paths);
            }
        }
        _ => {}
    }
}

/// Whether a place is a repeat: the root, or a place told apart by a
/// key that is shown.
fn repeats(index: usize, place: &Place) -> bool {
    matches!(place.placed, Placed::Element(_)) && (index == 0 || !place.key.is_empty())
}

fn unplaced(index: usize, place: &Place) -> PlaceError {
    PlaceError::Unplaced {
        place: index,
        path: place.path.clone(),
    }
}

/// The repeat nearest above a place, by its index among the repeats.
fn ancestor(
    elements: &[Place],
    repeat_of: &[Option<usize>],
    index: usize,
) -> Result<Option<usize>, PlaceError> {
    let mut at = elements[index].parent;
    while let Some(parent) = at {
        if parent >= index {
            return Err(PlaceError::Hanging { place: index });
        }
        if let Some(repeat) = repeat_of[parent] {
            return Ok(Some(repeat));
        }
        at = elements[parent].parent;
    }
    if index != 0 && elements[index].parent.is_none() {
        return Err(PlaceError::Hanging { place: index });
    }
    Ok(None)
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
        match attribute {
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
