//! What a commit found of the facts its transaction retracts, and in place of
//! which values it wrote others.
//!
//! A retraction of a fact that is not stored takes nothing, which is no
//! error: a rule may derive the fact, another writer may have taken it, or
//! another layer may hold it. The commit reads each fact it takes out
//! before it does, so it knows which were there, and a transaction asked to
//! [tell](super::Transaction::tell) hands that back. Nothing is read for
//! it, and a transaction not asked does nothing more than it did.
//!
//! So it is for a value written to a relation of one value: the commit finds
//! the value that stood there to put the new one in its place, and tells it.

use super::succession::Named;
use dialog_corpus::{Change, Entity, Fact, Relation, Value, ValueDataType};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::mem::take;
use std::sync::Arc;

/// A fact a transaction retracts, and whether its commit found it stored.
#[derive(Clone, Debug, PartialEq)]
pub struct Retraction {
    /// The layer the fact is retracted from:
    /// [`memory_layer`](crate::memory_layer) where the retraction names
    /// none.
    pub layer: Entity,
    /// The fact, as the transaction names it: through an `integer` field,
    /// `4`, where the fact it takes out holds `4.3`.
    pub fact: Fact,
    /// Whether the retraction took the fact out. For the primary and a
    /// durable layer, whether that layer stored it, or for the primary the
    /// branch's session overlay, which its commit takes it out of too. For
    /// a session layer, whether that layer stored it, or the stack read it
    /// as stored in the primary or a durable layer before the commit: a
    /// retraction from a session layer hides it there. One another session
    /// layer hides already is not read, and one another session layer stores
    /// goes on reading. A fact only a rule derives is not stored.
    /// Of a relation of one value, only the last is taken out.
    pub held: bool,
    /// What each retraction the transaction made of the fact did, in order,
    /// where the commit read the cell to say. Of a relation of one value one
    /// that names another than the last does nothing, and one after it may
    /// take the fact. `None`, and none past the end, where it is `held` that
    /// says.
    pub each: Vec<Option<RetractionOutcome>>,
    /// What the relation held of the entity before the commit, where the
    /// commit read all of it to say that a retraction of one value took
    /// nothing, the fact being [`Absent`](RetractionOutcome::Absent). A value
    /// close to the one named, such as a record that holds more, is found
    /// here. Empty where the commit looked for the one fact alone, as it does
    /// for a retraction from a relation of many values.
    pub beside: Vec<Value>,
}

/// A value a commit found where its transaction writes one to a relation of
/// one value.
#[derive(Clone, Debug, PartialEq)]
pub struct Replaced {
    /// The layer written to: [`memory_layer`](crate::memory_layer) where the
    /// write names none.
    pub layer: Entity,
    /// The fact that layer stored before the commit, the newest of the kind of
    /// value written: the one the write took the place of, or one that reads
    /// as the value written already, which the commit left as it was. A value
    /// a rule derives, or another layer shows over this one, is never it: a
    /// write takes the place of none of those.
    pub fact: Fact,
}

/// What one retraction of a fact did ([`Retraction::each`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetractionOutcome {
    /// It took the fact out.
    Taken,
    /// It did nothing: the fact was not there.
    Absent,
    /// It did nothing: it is of a relation of one value, and the fact was
    /// there, but another value was the last, the one a read returns.
    NotLast,
}

/// Where a commit puts what it found of the facts its transaction
/// retracts. Given to a transaction with
/// [`Transaction::tell`](super::Transaction::tell); a clone is the same
/// place.
///
/// It lists each fact once, by layer, entity and attribute: the ones whose
/// first write in the transaction is their retraction, and of a relation a
/// retraction of one value was made of, those it asserted before too. Of
/// any other fact the transaction asserted itself, its author knows. What a rule
/// retracts as the commit runs is not listed.
///
/// Beside them it holds what the transaction's writes to relations of one
/// value replaced ([`take_replaced`](Self::take_replaced)).
#[derive(Clone, Debug, Default)]
pub struct Retractions(Arc<Mutex<Told>>);

#[derive(Debug, Default)]
struct Told {
    retracted: Vec<Retraction>,
    replaced: Vec<Replaced>,
}

impl Retractions {
    /// A place nothing was put in yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// What the last commit told, taken out: empty before one has.
    ///
    /// It is told when the commit is minted, so it holds for the branch
    /// once that commit is published.
    pub fn take(&self) -> Vec<Retraction> {
        take(&mut self.0.lock().retracted)
    }

    /// What the last commit found stored where the transaction writes to
    /// relations of one value, taken out: once for each cell and kind of
    /// value, as it stood before the commit, whatever else the transaction
    /// writes there and in whatever order. A value
    /// this replica can't read is passed over, as a read does, and a cell
    /// where nothing else stood is not listed. It holds for the branch once
    /// the commit is published, as [`take`](Self::take).
    pub fn take_replaced(&self) -> Vec<Replaced> {
        take(&mut self.0.lock().replaced)
    }

    /// Hold nothing, for a transaction that is asked.
    pub(super) fn clear(&self) {
        *self.0.lock() = Told::default();
    }
}

/// A fact in a layer.
type At = (Entity, Relation, Entity, Value);

/// An attribute of an entity in a layer, and the kind of value written there.
type Cell = (Entity, Relation, Entity, ValueDataType);

/// The facts a commit was asked about, as it finds them out.
pub(super) struct Asked {
    into: Retractions,
    written: HashSet<At>,
    retracted: Vec<(Entity, Fact)>,
    listed: HashSet<At>,
    found: HashMap<At, bool>,
    each: HashMap<At, Vec<Option<RetractionOutcome>>>,
    asserted: HashMap<Cell, Change>,
    replaced: Vec<Replaced>,
    beside: HashMap<At, Vec<Value>>,
}

impl Asked {
    pub(super) fn new(into: Retractions) -> Self {
        Self {
            into,
            written: HashSet::new(),
            retracted: Vec::new(),
            listed: HashSet::new(),
            found: HashMap::new(),
            each: HashMap::new(),
            asserted: HashMap::new(),
            replaced: Vec::new(),
            beside: HashMap::new(),
        }
    }

    /// The cells the transaction writes under cardinality one, by layer, entity
    /// and attribute, each with one write of each kind of value.
    pub(super) fn asserted(&mut self) -> Vec<(Entity, Relation, Entity, Change)> {
        let mut asserted: Vec<_> = take(&mut self.asserted).into_iter().collect();
        asserted.sort_by(
            |((layer, the, of, kind), _), ((at, other, by, other_kind), _)| {
                (layer, of, the, kind).cmp(&(at, by, other, other_kind))
            },
        );
        let cell = |((layer, the, of, _), change)| (layer, the, of, change);
        asserted.into_iter().map(cell).collect()
    }

    /// What the commit found in them.
    pub(super) fn replaced(&mut self, replaced: Vec<Replaced>) {
        self.replaced = replaced;
    }

    /// Note a write of the transaction, in the order it made them: it asks
    /// about a fact whose first write is its retraction.
    pub(super) fn wrote(&mut self, layer: &Entity, the: &Relation, of: &Entity, change: &Change) {
        let value = change.value();
        let at = (layer.clone(), the.clone(), of.clone(), value.clone());
        if change.elects() {
            let cell = (layer.clone(), the.clone(), of.clone(), value.stratum());
            let first = self.asserted.entry(cell);
            first.or_insert_with(|| change.clone());
        }
        if self.written.insert(at.clone())
            && matches!(change, Change::Retract(_) | Change::RetractThrough(..))
        {
            let fact = Fact {
                the: the.clone(),
                of: of.clone(),
                is: value.clone(),
            };
            self.listed.insert(at);
            self.retracted.push((layer.clone(), fact));
        }
    }

    /// Whether `fact` was found in `layer`. The first answer of a fact
    /// stands: a later one is of what the commit had taken by then.
    pub(super) fn found(&mut self, layer: &Entity, fact: Fact, held: bool) {
        self.found
            .entry((layer.clone(), fact.the, fact.of, fact.is))
            .or_insert(held);
    }

    /// What the retractions of a fact do, as the commit named them. One the
    /// transaction asserted before is asked about too: which of its values is
    /// the last its author does not know.
    pub(super) fn named(&mut self, named: Named) {
        let Named {
            layer,
            fact,
            each,
            beside,
        } = named;
        let at = (layer, fact.the.clone(), fact.of.clone(), fact.is.clone());
        if self.listed.insert(at.clone()) {
            self.retracted.push((at.0.clone(), fact));
        }
        if !beside.is_empty() {
            self.beside.insert(at.clone(), beside);
        }
        self.each.insert(at, each);
    }

    /// Put the answers where the transaction asked for them. A fact no
    /// answer came for was not there: the commit drops a retraction it has
    /// nothing to do for.
    pub(super) fn tell(mut self) {
        // The writes of a layer are handed over in no order of their cells.
        self.retracted
            .sort_by(|(layer, fact), (other_layer, other)| {
                (layer, &fact.of, &fact.the).cmp(&(other_layer, &other.of, &other.the))
            });
        let retracted = self
            .retracted
            .into_iter()
            .map(|(layer, fact)| {
                let at = (layer, fact.the.clone(), fact.of.clone(), fact.is.clone());
                let each = self.each.remove(&at).unwrap_or_default();
                // What the commit found says nothing where every retraction
                // is told apart: it may be an assertion that took the fact.
                let held = match each.is_empty() || each.contains(&None) {
                    true => self.found.get(&at).copied().unwrap_or(false),
                    false => each.contains(&Some(RetractionOutcome::Taken)),
                };
                let beside = self.beside.remove(&at).unwrap_or_default();
                Retraction {
                    layer: at.0,
                    fact,
                    held,
                    each,
                    beside,
                }
            })
            .collect();
        *self.into.0.lock() = Told {
            retracted,
            replaced: self.replaced,
        };
    }
}
