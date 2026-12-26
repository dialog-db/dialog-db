#[cfg(feature = "count-rows")]
use std::cell::Cell;
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::mem::{swap, take};
use std::sync::Arc;

use super::{Match, READ};

/// `rows` with those that bind the same and lie in the same place made one:
/// at most one for each binding and layer, one for the primary, and one for
/// what was read from several layers, which lies in none.
///
/// What a member answers once for each place it lies in multiplies with
/// what the next answers so, and a body of `n` such members over facts two
/// layers hold gives `2^n` rows for one binding. Most of them say nothing
/// new: what was read from several layers never lies in one again, whatever
/// is joined to it. The one kept stands, in each variable, as the newest of
/// those it stands for, and cites every layer of theirs: an election ranks
/// by the newest and a report names the layers, so neither changes.
///
/// A member whose blank meets several values multiplies alike, within one
/// layer too: it answers one binding once for each value (#1390).
///
/// Rows are kept in the order they came.
pub(crate) fn one_a_place(rows: Vec<Match>) -> Vec<Match> {
    #[cfg(feature = "count-rows")]
    BUILT.with(|built| built.set(built.get() + rows.len()));
    if rows.len() < 2 {
        return rows;
    }
    let mut held: HashMap<u64, Vec<usize>> = HashMap::with_capacity(rows.len());
    let mut kept: Vec<Match> = Vec::new();
    let key = RandomState::new();
    for row in rows {
        let alike = held.entry(row.bound_hash(&key)).or_default();
        let layers = row.layers();
        let same = alike.iter().find(|at| {
            let other = &kept[**at];
            other.layers().lie_with(&layers) && other.binds_as(&row)
        });
        match same {
            Some(&at) => kept[at].take_in(row),
            None => {
                alike.push(kept.len());
                kept.push(row);
            }
        }
    }
    kept
}

/// Rows that bind the same and come one after another, made one for each
/// place as [`one_a_place`] makes them, and as they come: no more rows are
/// held than there are places.
#[derive(Default)]
pub(crate) struct Run {
    kept: Vec<Match>,
}

impl Run {
    /// Takes `row` in, and gives the rows of the run it ends, if it binds
    /// something else than they do.
    pub(crate) fn add(&mut self, row: Match) -> Vec<Match> {
        #[cfg(feature = "count-rows")]
        BUILT.with(|built| built.set(built.get() + 1));
        let ended = match self.kept.first() {
            Some(first) if !first.binds_as(&row) => take(&mut self.kept),
            _ => Vec::new(),
        };
        let layers = row.layers();
        let same = self
            .kept
            .iter_mut()
            .find(|kept| kept.layers().lie_with(&layers));
        match same {
            Some(kept) => kept.take_in(row),
            None => self.kept.push(row),
        }
        ended
    }

    /// The rows of the last run.
    pub(crate) fn end(self) -> Vec<Match> {
        self.kept
    }
}

#[cfg(feature = "count-rows")]
thread_local! {
    /// The rows [`one_a_place`] was given on this thread.
    static BUILT: Cell<usize> = const { Cell::new(0) };
}

/// The rows built on this thread, so far, by joining members that answer
/// once for each layer: what a test bounds the work of such a body by.
/// Behind the `count-rows` feature.
#[cfg(feature = "count-rows")]
pub fn rows_built() -> usize {
    BUILT.with(Cell::get)
}

impl Match {
    /// A hash of what this row binds, whatever order it was bound in, under
    /// `key`: a peer that knew the key could choose values whose rows all hash
    /// alike.
    fn bound_hash(&self, key: &RandomState) -> u64 {
        self.all_bindings().fold(0, |sum, (name, slot)| {
            sum.wrapping_add(key.hash_one((name, slot.binding())))
        })
    }

    /// Whether this row binds what `other` does, for the same caller.
    pub(crate) fn binds_as(&self, other: &Match) -> bool {
        let caller = |row: &Match| row.caller.as_ref().map(Arc::as_ptr);
        caller(self) == caller(other)
            && self.all_bindings().count() == other.all_bindings().count()
            && self
                .all_bindings()
                .all(|(name, slot)| other.get(name) == Some(slot.binding()))
    }

    /// Make `row`, which binds the same and lies in the same place, one with
    /// this one. What is kept is the newer, whose claims it goes on citing.
    fn take_in(&mut self, mut row: Match) {
        if self.newest() < row.newest() {
            swap(self, &mut row);
        }
        self.stand_for(&row);
    }

    /// Stand for `other` too, a row that binds the same: each variable as
    /// the newer of the two rows' facts, and read from the layers of both.
    fn stand_for(&mut self, other: &Match) {
        other.each_standing(|name, standing| {
            if name.is_empty() {
                let newer =
                    standing.is_versioned() && self.newest().is_none_or(|newest| newest < standing);
                match newer {
                    true => self.standings.push((READ.clone(), standing.clone())),
                    false => self.read_from(standing.layer),
                }
            } else if self
                .standing_of(name)
                .is_none_or(|held| standing.raises(&held))
            {
                self.cite_ranked(name, standing);
            } else {
                self.read_from(standing.layer);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use std::sync::Arc;

    use anyhow::Result;
    use dialog_corpus::history::Edition;
    use dialog_corpus::{Entity, Standing, Value};

    use super::super::Match;
    use super::one_a_place;
    use crate::Term;
    use crate::types::Any;

    /// A row binding `x` to `value`, from a fact of `edition` in `layer`.
    fn row(value: u128, edition: u64, layer: Option<&Entity>) -> Result<Match> {
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("x"), Value::UnsignedInt(value))?;
        let standing = Standing::new(Some((Edition::new(edition), [0; 32])));
        row.cite_variable_standing(&Arc::from("x"), standing.within(layer));
        Ok(row)
    }

    /// Rows that bind the same are one for each layer and one for those
    /// read from several, standing as the newest and citing every layer.
    /// Rows that bind another value, or serve another caller, are apart.
    #[dialog_common::test]
    fn it_keeps_a_row_a_binding_and_place() -> Result<()> {
        let layer = |name: &str| -> Result<Entity> { Ok(name.parse()?) };
        let (a, b, c) = (layer("memory:a")?, layer("memory:b")?, layer("memory:c")?);
        let both = |edition, one: &Entity, two: &Entity| -> Result<Match> {
            let mut both = row(1, edition, Some(one))?;
            both.share();
            both.combine(&row(1, 1, Some(two))?)
                .ok_or_else(|| anyhow::anyhow!("the rows agree"))
        };
        let called = row(1, 9, Some(&a))?.within(Arc::new(Match::new()));
        let kept = one_a_place(vec![
            row(1, 2, None)?,
            row(1, 3, Some(&a))?,
            both(4, &a, &b)?,
            row(2, 1, Some(&a))?,
            row(1, 5, Some(&a))?,
            both(6, &b, &c)?,
            row(1, 1, None)?,
            called,
        ]);
        let said: Vec<(Option<Value>, Option<u64>, usize)> = kept
            .iter()
            .map(|row| {
                let at = |edition| Standing::new(Some((Edition::new(edition), [0; 32])));
                let edition = row
                    .standing_of("x")
                    .and_then(|standing| (0..10).find(|edition| at(*edition) >= standing));
                (
                    row.value_of("x").cloned(),
                    edition,
                    row.layers().as_slice().len(),
                )
            })
            .collect();
        let one = Some(Value::UnsignedInt(1));
        let two = Some(Value::UnsignedInt(2));
        assert_eq!(
            said,
            [
                (one.clone(), Some(2), 0),
                (one.clone(), Some(5), 1),
                (one.clone(), Some(6), 3),
                (two, Some(1), 1),
                (one, Some(9), 1),
            ]
        );
        Ok(())
    }
}
