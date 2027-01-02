//! The rows missing from what a query answered, for a value past a limit:
//! which rules left them out, and of which things.

use std::collections::btree_map::Entry as Slot;
use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Entity;
use dialog_query::unmade::{LeftOut, ValueLimit};

use crate::Entry;

/// The things some rows are about.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Things {
    known: BTreeSet<Entity>,
    /// Whether there are more: past as many as are kept, or ones the row
    /// does not say.
    more: bool,
}

impl Things {
    /// How many are kept by name.
    pub(crate) const KEPT: usize = 256;

    /// Add `thing`, or that there is one, keeping no more than `most` by
    /// name.
    pub(crate) fn add(&mut self, thing: Option<Entity>, most: usize) {
        match thing {
            Some(thing) if self.known.contains(&thing) => {}
            Some(thing) if self.known.len() < most => {
                self.known.insert(thing);
            }
            _ => self.more = true,
        }
    }

    /// Whether another would change nothing.
    pub(crate) fn is_full(&self) -> bool {
        self.more
    }

    /// Whether there are none.
    pub(crate) fn is_empty(&self) -> bool {
        self.known.is_empty() && !self.more
    }
}

/// The missing rows of a query, by the rule that would have made the value,
/// `None` for the query itself, and the limit it met.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Missing(BTreeMap<(Option<Entity>, ValueLimit), Things>);

impl Missing {
    /// Whether no row is missing.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Add the rows about `things` that were left out as `row` was.
    pub(crate) fn add(&mut self, row: &LeftOut, things: Things) {
        if things.is_empty() {
            return;
        }
        if row.rules().is_empty() {
            return self.join((None, row.limit()), things);
        }
        for rule in row.rules().iter() {
            self.join((Some(rule.clone()), row.limit()), things.clone());
        }
    }

    /// Add the rows of `other`.
    pub(crate) fn extend(&mut self, other: Self) {
        for (line, things) in other.0 {
            self.join(line, things);
        }
    }

    fn join(&mut self, line: (Option<Entity>, ValueLimit), things: Things) {
        match self.0.entry(line) {
            Slot::Vacant(slot) => {
                slot.insert(things);
            }
            Slot::Occupied(mut slot) => {
                let held = slot.get_mut();
                held.more |= things.more;
                for thing in things.known {
                    held.add(Some(thing), Things::KEPT);
                }
            }
        }
    }

    /// Forget the rows about `thing` that the rules of `direct` left out.
    /// Where there were more than are kept by name, the rule is still said
    /// to leave some out.
    pub(crate) fn forget(&mut self, thing: &Entity, direct: &BTreeSet<Option<Entity>>) {
        self.0.retain(|(rule, _), things| {
            if direct.contains(rule) {
                things.known.remove(thing);
            }
            !things.is_empty()
        });
    }

    /// The things the rows are about, those kept by name.
    pub(crate) fn things(&self) -> impl Iterator<Item = &Entity> {
        self.0.values().flat_map(|things| &things.known)
    }

    /// What a report says of them: each rule and limit once.
    pub(crate) fn entries(&self) -> impl Iterator<Item = Entry> + '_ {
        self.0.keys().map(|(rule, limit)| Entry::RowsLeftOut {
            rule: rule.clone(),
            limit: *limit,
        })
    }
}
