//! A temporary producer of a view's per-level changes: it reads the
//! instances the view's layers keep and says them as the mount layer's
//! input, chain by chain.
//!
//! The engine's nested fold is to produce these changes, one standing
//! fold per chain (`design/views/plan.md`, step 4). Until it does, this
//! adapter does, from the [`Maintainer`] that keeps the view from its
//! layers' rows. It is deleted when both of these hold:
//!
//! - the per-level change pull request is on `main`;
//! - the lowering of a view to one nested fold per chain passes the
//!   mount layer's tests with this module deleted.
//!
//! Nothing downstream of [`Frame`] knows which produced it. 0.6 does not
//! ship views produced through it.
//!
//! It holds each chain's rows as it last said them and, after each
//! change to the tree, says what differs: a snapshot the first time,
//! then a batch for each chain whose rows moved. A chain's generation
//! counts its batches. Each call reads the whole view again, so a change
//! costs the size of the view, not of the change; that is the slack the
//! engine's producer takes away.

use std::collections::BTreeMap;

use dialog_corpus::Value;

use super::mount::{
    Broadcast, Chain, ChainId, Frame, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot,
    RowKey,
};
use super::places::{Lands, PlaceError, Places};
use super::plan::Plan;
use super::tree::{Chain as Instance, Maintainer, key_values};

/// A chain's rows, each by its key path from the root; only the rows of
/// the levels it owns.
type Rows = BTreeMap<Vec<RowKey>, Holes>;

/// A level of a chain's line: its place, the fields its rows are keyed
/// by, and where its holes are read.
#[derive(Clone, Debug)]
struct Level {
    place: usize,
    key: Vec<String>,
    /// Each hole: its field, the place of the element it lands in, and
    /// how many places below the row's own that element stands.
    holes: Vec<(String, usize, usize)>,
    /// Each attribute of the row's own element a hole fills, with the
    /// hole's field.
    attributes: Vec<(String, String)>,
}

/// A row that names a view to draw it by: its chain, its keys, the
/// view's name and the subject it is opened for.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Named {
    pub(crate) chain: ChainId,
    pub(crate) keys: Vec<RowKey>,
    pub(crate) view: String,
    pub(crate) subject: Value,
}

/// The view a row names and the subject it is drawn for, where it names
/// one: today, as the paged spike wrote it, an element whose `subject`
/// and `data-view` attributes a row fills,
/// `[:list-row {:subject ?r :data-view ?v}]`. How a row names its view
/// is open with the facets (`design/views/facets.md`); this is the one
/// place that reads it.
fn names(level: &Level, holes: &Holes) -> Option<(String, Value)> {
    let field = |attribute: &str| {
        level
            .attributes
            .iter()
            .find(|(name, _)| name == attribute)
            .and_then(|(_, field)| holes.get(field).cloned().flatten())
    };
    match (field("data-view")?, field("subject")?) {
        (Value::String(view), subject) => Some((view, subject)),
        _ => None,
    }
}

/// The per-level changes of one view, said from its maintainer.
#[derive(Clone, Debug)]
pub struct Levels {
    chains: Vec<Chain>,
    /// For each chain, its levels from the root down: the shared ones
    /// first, then its own.
    lines: Vec<Vec<Level>>,
    /// For each chain, the generation and rows last said of it.
    held: Vec<Option<(u64, Rows)>>,
}

impl Levels {
    /// The levels of a view's plan.
    pub fn new(plan: &Plan) -> Result<Self, PlaceError> {
        let places = Places::of(plan)?;
        let chains = places.chains().to_vec();
        let mut lines: Vec<Vec<Level>> = Vec::new();
        for chain in &chains {
            let mut line: Vec<Level> = match &chain.parent {
                None => Vec::new(),
                Some(parent) => chains
                    .iter()
                    .position(|other| &other.id == parent)
                    .and_then(|at| lines.get(at))
                    .map(|line| line[..chain.shared.min(line.len())].to_vec())
                    .unwrap_or_default(),
            };
            let mut depth = chain.shared;
            while let Some(repeat) = places.get(&chain.id, depth) {
                let place = &plan.elements[repeat.place];
                let holes = repeat
                    .holes
                    .iter()
                    .map(|hole| {
                        let mut path = place.path.clone();
                        path.extend(&hole.element);
                        let at = plan
                            .elements
                            .iter()
                            .position(|other| other.path == path)
                            .ok_or(PlaceError::Unplaced {
                                place: repeat.place,
                                path,
                            })?;
                        Ok((hole.field.clone(), at, hole.element.len()))
                    })
                    .collect::<Result<_, PlaceError>>()?;
                let attributes = repeat
                    .holes
                    .iter()
                    .filter(|hole| hole.element.is_empty())
                    .filter_map(|hole| match &hole.lands {
                        Lands::Attribute(name) => Some((name.clone(), hole.field.clone())),
                        _ => None,
                    })
                    .collect();
                line.push(Level {
                    place: repeat.place,
                    key: place.key.clone(),
                    holes,
                    attributes,
                });
                depth += 1;
            }
            lines.push(line);
        }
        Ok(Self {
            held: vec![None; chains.len()],
            chains,
            lines,
        })
    }

    /// The chains, as [`Mount::new`](super::mount::Mount::new) takes
    /// them.
    pub fn chains(&self) -> &[Chain] {
        &self.chains
    }

    /// What changed of each chain since the last frame, as the
    /// maintainer's tree stands now: every chain's snapshot the first
    /// time, then a batch for each chain whose rows differ.
    pub(crate) fn frame(&mut self, maintainer: &Maintainer) -> Frame {
        let mut frame = Vec::new();
        for (index, chain) in self.chains.iter().enumerate() {
            let now = self.rows(index, maintainer);
            match self.held[index].take() {
                None => {
                    frame.push(Broadcast::Snapshot(LevelSnapshot {
                        chain: chain.id.clone(),
                        generation: 0,
                        lineage: None,
                        rows: forest(&now, 0),
                    }));
                    self.held[index] = Some((0, now));
                }
                Some((generation, was)) => {
                    let changes = changes(&was, &now);
                    if changes.is_empty() {
                        self.held[index] = Some((generation, was));
                        continue;
                    }
                    frame.push(Broadcast::Batch(LevelBatch {
                        chain: chain.id.clone(),
                        from: generation,
                        to: generation + 1,
                        lineage: None,
                        changes,
                    }));
                    self.held[index] = Some((generation + 1, now));
                }
            }
        }
        frame
    }

    /// Every chain as last said, each a snapshot at its generation: what
    /// a receiver that holds nothing, or is out of date, is sent.
    pub fn snapshot(&self) -> Frame {
        self.chains
            .iter()
            .zip(&self.held)
            .filter_map(|(chain, held)| {
                let (generation, rows) = held.as_ref()?;
                Some(Broadcast::Snapshot(LevelSnapshot {
                    chain: chain.id.clone(),
                    generation: *generation,
                    lineage: None,
                    rows: forest(rows, 0),
                }))
            })
            .collect()
    }

    /// Every row last said that names a view to draw it by.
    pub(crate) fn named(&self) -> Vec<Named> {
        let mut found = Vec::new();
        for (index, chain) in self.chains.iter().enumerate() {
            let Some((_, rows)) = &self.held[index] else {
                continue;
            };
            for (keys, holes) in rows {
                let level = keys
                    .len()
                    .checked_sub(1)
                    .and_then(|at| self.lines[index].get(at));
                if let Some((view, subject)) = level.and_then(|level| names(level, holes)) {
                    found.push(Named {
                        chain: chain.id.clone(),
                        keys: keys.clone(),
                        view,
                        subject,
                    });
                }
            }
        }
        found
    }

    /// The rows of a chain as the tree stands.
    fn rows(&self, chain: usize, maintainer: &Maintainer) -> Rows {
        let mut rows = Rows::new();
        let line = &self.lines[chain];
        let shared = self.chains[chain].shared;
        let mut open: Vec<(usize, Instance, Vec<RowKey>)> = line
            .first()
            .map(|level| maintainer.instances(None, level.place))
            .unwrap_or_default()
            .into_iter()
            .map(|instance| (0, instance, Vec::new()))
            .collect();
        while let Some((depth, instance, mut keys)) = open.pop() {
            let level = &line[depth];
            let values = key_values(&instance);
            keys.push(RowKey::new(
                level
                    .key
                    .iter()
                    .map(String::as_str)
                    .zip(values.into_iter().map(Some)),
            ));
            if depth >= shared {
                let mut holes = Holes::new();
                for (field, at, below) in &level.holes {
                    let mut chain = instance.clone();
                    chain.extend(std::iter::repeat_n(Vec::new(), *below));
                    let value = maintainer.values(*at, &chain).remove(field);
                    holes.insert(field.clone(), value);
                }
                rows.insert(keys.clone(), holes);
            }
            if let Some(next) = line.get(depth + 1) {
                for below in maintainer.instances(Some((level.place, &instance)), next.place) {
                    open.push((depth + 1, below, keys.clone()));
                }
            }
        }
        rows
    }
}

/// The rows of `rows` from key depth `from` down, as trees: a row of a
/// level the chain does not own stands as its parent, with no holes.
fn forest(rows: &Rows, from: usize) -> Vec<LevelRow> {
    let mut roots: Vec<LevelRow> = Vec::new();
    for (keys, holes) in rows {
        let mut level = &mut roots;
        let Some(rest) = keys.get(from..) else {
            continue;
        };
        for (depth, key) in rest.iter().enumerate() {
            if level.last().is_none_or(|row| &row.key != key) {
                level.push(LevelRow {
                    key: key.clone(),
                    holes: Holes::new(),
                    children: Vec::new(),
                });
            }
            let Some(row) = level.last_mut() else { break };
            if depth + 1 == rest.len() {
                row.holes = holes.clone();
            }
            level = &mut row.children;
        }
    }
    roots
}

/// What takes a chain from `was` to `now`: the topmost rows that went
/// and that came, a row that came with every row under it, and the
/// holes that changed of each row in both.
fn changes(was: &Rows, now: &Rows) -> Vec<LevelChange> {
    let mut found = Vec::new();
    let mut top: Option<&Vec<RowKey>> = None;
    for keys in was.keys().filter(|keys| !now.contains_key(*keys)) {
        if top.is_some_and(|top| keys.starts_with(top)) {
            continue;
        }
        top = Some(keys);
        if let Some((key, parents)) = keys.split_last() {
            found.push(LevelChange::Retracted {
                parents: parents.to_vec(),
                key: key.clone(),
            });
        }
    }
    let mut top: Option<&Vec<RowKey>> = None;
    for keys in now.keys().filter(|keys| !was.contains_key(*keys)) {
        if top.is_some_and(|top| keys.starts_with(top)) {
            continue;
        }
        top = Some(keys);
        let under: Rows = now
            .range(keys.clone()..)
            .take_while(|(held, _)| held.starts_with(keys))
            .map(|(held, holes)| (held.clone(), holes.clone()))
            .collect();
        if let (Some(row), Some((_, parents))) =
            (forest(&under, keys.len() - 1).pop(), keys.split_last())
        {
            found.push(LevelChange::Asserted {
                parents: parents.to_vec(),
                row,
            });
        }
    }
    for (keys, holes) in now {
        let Some(before) = was.get(keys) else {
            continue;
        };
        let mut differ: Holes = holes
            .iter()
            .filter(|(field, value)| before.get(*field) != Some(*value))
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect();
        for field in before.keys().filter(|field| !holes.contains_key(*field)) {
            differ.insert(field.clone(), None);
        }
        if let (false, Some((key, parents))) = (differ.is_empty(), keys.split_last()) {
            found.push(LevelChange::Changed {
                parents: parents.to_vec(),
                key: key.clone(),
                holes: differ,
            });
        }
    }
    found
}
