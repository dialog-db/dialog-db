//! A view whose rows name the views they are drawn by, each opened for
//! its row's subject under the row.
//!
//! The paged spike's list says one place per member, naming the member
//! and the query that draws it: `[:list-row {:subject ?r :data-view ?v}]`.
//! Its test drew each row by hand. [`Drawn`] does it: for each row that
//! names a view, it opens that view for the subject, says its chains as
//! chains opened under the row, and its changes under the row's keys. A
//! row that leaves takes its view with it: the view's chains close, and
//! its subscription is dropped. A row whose view cannot be opened is
//! said as unresolved, for that row alone.
//!
//! The view a name stands for is the embedder's [`Resolver`]: the one
//! place a rule for the renderer's facet can choose it.

use std::collections::BTreeMap;

use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::Value;

use super::{Live, LiveError, Reader, Watched};
use crate::view::levels::Named;
use crate::view::mount::{
    Broadcast, Chain, ChainId, Frame, LevelChange, LevelRow, Opened, RowKey, ViewError,
};
use crate::view::plan::Plan;

/// What a view's name stands for: the plan of the view, asked for
/// whatever entity it is opened for. A closure from the name is one.
pub trait Resolver: ConditionalSend + ConditionalSync {
    /// The plan of the view named `name`.
    fn resolve(&self, name: &str) -> Result<Plan, ViewError>;
}

impl<F> Resolver for F
where
    F: Fn(&str) -> Result<Plan, ViewError> + ConditionalSend + ConditionalSync,
{
    fn resolve(&self, name: &str) -> Result<Plan, ViewError> {
        self(name)
    }
}

/// A row's view, opened for its subject.
struct Opening {
    view: String,
    subject: Value,
    /// The view kept current, or why it could not be opened.
    watched: Result<Watched, ViewError>,
    /// The ids of the view's chains, as opened under the row.
    chains: Vec<ChainId>,
}

/// A view kept current, each of its rows that names a view drawn by it.
pub struct Drawn {
    live: Live,
    page: Watched,
    resolve: Box<dyn Resolver>,
    /// Each row that names a view, by its chain and keys.
    rows: BTreeMap<(ChainId, Vec<RowKey>), Opening>,
}

impl Drawn {
    /// The view `plan` kept current for `entity`, each row that names a
    /// view drawn by the view `resolve` gives for that name.
    pub fn new(
        live: Live,
        plan: Plan,
        entity: Option<Value>,
        resolve: Box<dyn Resolver>,
    ) -> Result<Self, LiveError> {
        let page = live.watch(plan, entity)?;
        Ok(Self {
            live,
            page,
            resolve,
            rows: BTreeMap::new(),
        })
    }

    /// The chains of the view itself, as
    /// [`Mount::new`](crate::view::mount::Mount::new) takes them. A row's
    /// view's chains are opened by the frames.
    pub fn chains(&mut self) -> Result<&[Chain], LiveError> {
        self.page.chains()
    }

    /// How many rows are drawn by a view opened for them now.
    pub fn opened(&self) -> usize {
        self.rows
            .values()
            .filter(|opening| opening.watched.is_ok())
            .count()
    }

    /// Poll the view and every row's view, and say what changed as one
    /// frame: the view's own changes first, then those of the rows'
    /// views, each opened, closed or changed under its row.
    pub async fn poll<E: Reader>(&mut self, env: &E) -> Result<Frame, LiveError> {
        self.page.poll(env).await?;
        let mut frame = self.page.frame()?;
        let named: BTreeMap<(ChainId, Vec<RowKey>), Named> = self
            .page
            .named()
            .into_iter()
            .map(|named| ((named.chain.clone(), named.keys.clone()), named))
            .collect();
        // A row gone, or naming another view or subject now, closes what
        // was opened for it.
        let gone: Vec<(ChainId, Vec<RowKey>)> = self
            .rows
            .iter()
            .filter(|(at, opening)| {
                named
                    .get(*at)
                    .is_none_or(|now| now.view != opening.view || now.subject != opening.subject)
            })
            .map(|(at, _)| at.clone())
            .collect();
        for at in gone {
            if let Some(opening) = self.rows.remove(&at) {
                frame.extend(opening.chains.into_iter().rev().map(Broadcast::Close));
            }
        }
        // A row still drawn says what changed of its view.
        for ((chain, keys), opening) in &mut self.rows {
            if let Ok(watched) = &mut opening.watched {
                watched.poll(env).await?;
                let said = watched.frame()?;
                frame.extend(said.into_iter().map(|said| under(chain, keys, said)));
            }
        }
        // A row new to the view opens its view, or says why not.
        for ((chain, keys), row) in named {
            if self.rows.contains_key(&(chain.clone(), keys.clone())) {
                continue;
            }
            let mut opening = Opening {
                view: row.view.clone(),
                subject: row.subject.clone(),
                watched: self.resolve.resolve(&row.view).and_then(|plan| {
                    self.live
                        .watch(plan, Some(row.subject.clone()))
                        .map_err(|error| ViewError::Unopened(row.view.clone(), error.to_string()))
                }),
                chains: Vec::new(),
            };
            match &mut opening.watched {
                Ok(watched) => {
                    for inner in watched.chains()?.to_vec() {
                        let opened = opened(&chain, &keys, &row.view, &inner);
                        opening.chains.push(opened.chain.id.clone());
                        frame.push(Broadcast::Open(opened));
                    }
                    watched.poll(env).await?;
                    let said = watched.frame()?;
                    frame.extend(said.into_iter().map(|said| under(&chain, &keys, said)));
                }
                Err(error) => frame.push(Broadcast::Unresolved {
                    chain: chain.clone(),
                    keys: keys.clone(),
                    error: error.clone(),
                }),
            }
            self.rows.insert((chain, keys), opening);
        }
        Ok(frame)
    }
}

/// The name of a row's view's chain, opened under the row: unique to the
/// row, its view's chain, and the chain the row is of.
fn named(chain: &str, keys: &[RowKey], inner: &str) -> ChainId {
    let row: String = keys
        .iter()
        .flat_map(RowKey::bytes)
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("{chain}@{row}/{inner}")
}

/// A chain of a row's view, opened under the row.
fn opened(chain: &str, keys: &[RowKey], view: &str, inner: &Chain) -> Opened {
    Opened {
        chain: Chain {
            id: named(chain, keys, &inner.id),
            parent: Some(match &inner.parent {
                None => chain.to_string(),
                Some(parent) => named(chain, keys, parent),
            }),
            shared: keys.len() + inner.shared,
        },
        view: view.to_string(),
        inner: inner.id.clone(),
        offset: keys.len(),
    }
}

/// A broadcast of a row's view, said under the row: its chain renamed,
/// its rows under the row's keys.
fn under(chain: &str, keys: &[RowKey], said: Broadcast) -> Broadcast {
    let parents =
        |inner: Vec<RowKey>| -> Vec<RowKey> { keys.iter().cloned().chain(inner).collect() };
    match said {
        Broadcast::Batch(mut batch) => {
            batch.chain = named(chain, keys, &batch.chain);
            batch.changes = batch
                .changes
                .into_iter()
                .map(|change| match change {
                    LevelChange::Asserted {
                        parents: inner,
                        row,
                    } => LevelChange::Asserted {
                        parents: parents(inner),
                        row,
                    },
                    LevelChange::Retracted {
                        parents: inner,
                        key,
                    } => LevelChange::Retracted {
                        parents: parents(inner),
                        key,
                    },
                    LevelChange::Changed {
                        parents: inner,
                        key,
                        holes,
                    } => LevelChange::Changed {
                        parents: parents(inner),
                        key,
                        holes,
                    },
                })
                .collect();
            Broadcast::Batch(batch)
        }
        Broadcast::Snapshot(mut snapshot) => {
            snapshot.chain = named(chain, keys, &snapshot.chain);
            if !snapshot.rows.is_empty() {
                for key in keys.iter().rev() {
                    snapshot.rows = vec![LevelRow {
                        key: key.clone(),
                        holes: Default::default(),
                        children: std::mem::take(&mut snapshot.rows),
                    }];
                }
            }
            Broadcast::Snapshot(snapshot)
        }
        other => other,
    }
}
