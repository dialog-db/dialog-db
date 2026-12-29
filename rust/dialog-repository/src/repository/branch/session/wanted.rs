//! The lookups of rows a query holds, waiting to be made.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use dialog_corpus::selector::Constrained;
use dialog_corpus::{Relation, Selector};
use parking_lot::Mutex;

/// How many lookups of one relation wait at most: twice the thousand rows a
/// counted range holds at once, as a query can read the relation again beside
/// the range, and asks for the same cells once more after they were taken.
const OF_ONE: usize = 2048;

/// How many wait at most between all relations: a thousand of each of eight.
/// One takes some 700 bytes where the names in it are short, so a query that
/// has all of them waits with about five and a half megabytes. That is no
/// bound: the entity and the relation of each are held as they are written,
/// and long ones take as much more as they are longer.
const OF_ALL: usize = 8192;

/// How many relations are told apart; those past them count as one.
const RELATIONS: usize = 64;

/// Lookups the query will make itself once its reader asks for their rows
/// ([`Likelihood::Needed`](dialog_corpus::Likelihood::Needed)), in the order
/// they were asked for.
///
/// They are taken only while the query waits for something. Until then one
/// more is added for each row that passes, by each premise it passes, and
/// nobody says which rows have been read since. So some have to be dropped,
/// and of one relation those are the oldest, whose rows went first. They are
/// not the oldest of all: a premise that holds a thousand rows asks for them
/// at once, before the premises after it ask for anything, and each of its
/// lookups lost is a round trip of its own.
#[derive(Debug, Default)]
pub(super) struct Wanted(Mutex<Waiting>);

#[derive(Debug, Default)]
struct Waiting {
    /// The number the next one gets.
    next: u64,
    lookups: BTreeMap<u64, Arc<Selector<Constrained>>>,
    known: HashSet<Arc<Selector<Constrained>>>,
    /// The numbers of each relation's, the oldest first.
    of: Vec<(Option<Relation>, VecDeque<u64>)>,
}

impl Wanted {
    /// Add `lookup`, unless it waits already.
    pub(super) fn add(&self, lookup: Selector<Constrained>) {
        self.0.lock().add(Arc::new(lookup));
    }

    /// Take the one asked for first.
    pub(super) fn take(&self) -> Option<Selector<Constrained>> {
        let mut waiting = self.0.lock();
        let at = *waiting.lookups.first_key_value()?.0;
        let relation = waiting
            .of
            .iter()
            .position(|(_, numbers)| numbers.front() == Some(&at))?;
        waiting.drop_first(relation).map(Arc::unwrap_or_clone)
    }
}

impl Waiting {
    fn add(&mut self, lookup: Arc<Selector<Constrained>>) {
        if !self.known.insert(lookup.clone()) {
            return;
        }
        let relation = self.relation(lookup.attribute());
        if self.of[relation].1.len() >= OF_ONE {
            self.drop_first(relation);
        } else if self.lookups.len() >= OF_ALL {
            let most = (0..self.of.len()).max_by_key(|at| self.of[*at].1.len());
            most.and_then(|most| self.drop_first(most));
        }
        self.of[relation].1.push_back(self.next);
        self.lookups.insert(self.next, lookup);
        self.next += 1;
    }

    /// Where the numbers of `relation` are.
    fn relation(&mut self, relation: Option<&Relation>) -> usize {
        let held = self.of.iter().position(|(of, _)| of.as_ref() == relation);
        held.unwrap_or_else(|| {
            if self.of.len() < RELATIONS {
                self.of.push((relation.cloned(), VecDeque::new()));
            }
            self.of.len() - 1
        })
    }

    /// Take the oldest of the relation at `relation`.
    fn drop_first(&mut self, relation: usize) -> Option<Arc<Selector<Constrained>>> {
        let at = self.of[relation].1.pop_front()?;
        let lookup = self.lookups.remove(&at)?;
        self.known.remove(&lookup);
        Some(lookup)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::iter::from_fn;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// The lookup of `row`'s cell of the relation numbered `relation`.
    fn lookup(relation: usize, row: usize) -> Selector<Constrained> {
        Selector::new()
            .the(format!("a/r{relation}").parse().expect("a relation"))
            .of(format!("p:{row}").parse().expect("an entity"))
    }

    fn taken(wanted: &Wanted) -> Vec<Selector<Constrained>> {
        from_fn(|| wanted.take()).collect()
    }

    /// They come in the order they were asked for, whatever the relation, and
    /// each once.
    #[dialog_common::test]
    fn it_hands_out_the_first_asked_for() {
        let wanted = Wanted::default();
        for (relation, row) in [(1, 1), (2, 1), (1, 1), (1, 2), (2, 1)] {
            wanted.add(lookup(relation, row));
        }
        assert_eq!(taken(&wanted), [lookup(1, 1), lookup(2, 1), lookup(1, 2)]);
        wanted.add(lookup(1, 1));
        assert_eq!(taken(&wanted), [lookup(1, 1)], "made once, asked again");
    }

    /// A range asks for the cells of a thousand rows, and those rows then
    /// pass seven other premises, each of which asks for its own: none of
    /// the range's is lost.
    #[dialog_common::test]
    fn it_loses_none_of_a_relation_to_the_others() {
        let wanted = Wanted::default();
        for row in 0..1024 {
            wanted.add(lookup(0, row));
        }
        for row in 0..1024 {
            for relation in 1..8 {
                wanted.add(lookup(relation, row));
            }
        }
        let taken = taken(&wanted);
        assert_eq!(taken.len(), OF_ALL);
        let range: Vec<_> = (0..1024).map(|row| lookup(0, row)).collect();
        assert_eq!(taken[..1024], range);
    }

    /// However many rows pass, and however many relations are read, no more
    /// wait than there is room for, and what goes is the oldest of the
    /// relation that has the most.
    #[dialog_common::test]
    fn it_holds_no_more_than_it_may() {
        let wanted = Wanted::default();
        for row in 0..3 * OF_ONE {
            wanted.add(lookup(0, row));
        }
        let kept = taken(&wanted);
        assert_eq!(kept.len(), OF_ONE);
        assert_eq!(kept.first(), Some(&lookup(0, 2 * OF_ONE)));

        for row in 0..200 {
            for relation in 0..3 * RELATIONS {
                wanted.add(lookup(relation, row));
            }
        }
        let kept = taken(&wanted);
        assert!(kept.len() <= OF_ALL, "{}", kept.len());
        let last = kept.iter().filter(|kept| **kept == lookup(1, 199));
        assert_eq!(last.count(), 1, "the freshest of each are there");
        assert!(wanted.0.lock().known.is_empty());
    }
}
