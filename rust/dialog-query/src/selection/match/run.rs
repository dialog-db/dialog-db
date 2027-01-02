#[cfg(feature = "count-rows")]
use std::cell::Cell;
use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::mem::{swap, take};
use std::sync::Arc;

use super::{Match, READ};

/// Rows that bind the same and come one after another, made one as they
/// come.
///
/// A member whose blank meets several values answers one binding once for
/// each value, and `n` such members multiply (#1390). The row kept stands,
/// in each variable, as the newest of those it stands for, since an
/// election ranks by the newest.
#[derive(Default)]
pub(crate) struct Run {
    kept: Option<Match>,
    unread: Unread,
}

/// The variables of a body that nothing reads, by which two of its rows are
/// not told apart: the layers it reads in and names nowhere else
/// ([`TypeEnv::unread`](crate::rule::types::TypeEnv::unread)).
pub(crate) type Unread = Arc<[String]>;

impl Run {
    /// A run of rows that bind the same but for the variables `unread` names.
    pub(crate) fn but_for(unread: Unread) -> Self {
        Run { kept: None, unread }
    }

    /// Takes `row` in, and gives the row of the run it ends, if it binds
    /// something else than that does.
    pub(crate) fn add(&mut self, row: Match) -> Option<Match> {
        #[cfg(feature = "count-rows")]
        BUILT.with(|built| built.set(built.get() + 1));
        match &mut self.kept {
            Some(kept) if kept.binds_as(&row, &self.unread) => {
                kept.take_in(row);
                None
            }
            kept => kept.replace(row),
        }
    }

    /// The row of the last run.
    pub(crate) fn end(mut self) -> Option<Match> {
        take(&mut self.kept)
    }
}

/// One row for each binding among `rows`, whatever they bind the variables
/// `unread` names to, in the order they came, each kept as [`Run`] keeps it.
pub(crate) fn one_each(rows: Vec<Match>, unread: &[String]) -> Vec<Match> {
    #[cfg(feature = "count-rows")]
    BUILT.with(|built| built.set(built.get() + rows.len()));
    if rows.len() < 2 {
        return rows;
    }
    let mut held: HashMap<u64, Vec<usize>> = HashMap::with_capacity(rows.len());
    let mut kept: Vec<Match> = Vec::new();
    let key = RandomState::new();
    for row in rows {
        let alike = held.entry(row.bound_hash(&key, unread)).or_default();
        match alike.iter().find(|at| kept[**at].binds_as(&row, unread)) {
            Some(&at) => kept[at].take_in(row),
            None => {
                alike.push(kept.len());
                kept.push(row);
            }
        }
    }
    kept
}

#[cfg(feature = "count-rows")]
thread_local! {
    /// The rows [`Run`] and [`one_each`] were given on this thread.
    static BUILT: Cell<usize> = const { Cell::new(0) };
}

/// The rows built on this thread, so far, by joining members that answer
/// one binding several times: what a test bounds the work of such a body by.
/// Behind the `count-rows` feature.
#[cfg(feature = "count-rows")]
pub fn rows_built() -> usize {
    BUILT.with(Cell::get)
}

/// Whether `unread` names `name`.
fn among(unread: &[String], name: &str) -> bool {
    unread.iter().any(|unread| unread == name)
}

impl Match {
    /// A hash of what this row binds, whatever order it was bound in, under
    /// `key`: a peer that knew the key could choose values whose rows all hash
    /// alike.
    fn bound_hash(&self, key: &RandomState, unread: &[String]) -> u64 {
        let read = self.all_bindings().filter(|(name, _)| !among(unread, name));
        read.fold(0, |sum, (name, slot)| {
            sum.wrapping_add(key.hash_one((name, slot.binding())))
        })
    }

    /// Whether this row binds what `other` does, for the same caller: the same
    /// variables, and each to the same but those `unread` names.
    pub(crate) fn binds_as(&self, other: &Match, unread: &[String]) -> bool {
        let caller = |row: &Match| row.caller.as_ref().map(Arc::as_ptr);
        caller(self) == caller(other)
            && self.all_bindings().count() == other.all_bindings().count()
            && self.all_bindings().all(|(name, slot)| {
                let bound = other.get(name);
                bound == Some(slot.binding()) || (bound.is_some() && among(unread, name))
            })
    }

    /// Make `row`, which binds the same, one with this one. What is kept is
    /// the newer, whose claims it goes on citing.
    fn take_in(&mut self, mut row: Match) {
        if self.newest() < row.newest() {
            swap(self, &mut row);
        }
        self.stand_for(&row);
    }

    /// Stand for `other` too, a row that binds the same: each variable as
    /// the newer of the two rows' facts.
    fn stand_for(&mut self, other: &Match) {
        other.each_standing(|name, standing| {
            if name.is_empty() {
                if self.newest().is_none_or(|newest| newest < standing) {
                    self.standings.push((READ.clone(), standing.clone()));
                }
            } else if self
                .standing_of(name)
                .is_none_or(|held| standing.raises(&held))
            {
                self.cite_ranked(name, standing);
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
    use dialog_corpus::{Standing, Value};

    use super::{Match, Run};
    use crate::Term;
    use crate::types::Any;

    /// A row binding `x` to `value`, from a fact of `edition`.
    fn row(value: u128, edition: u64) -> Result<Match> {
        let mut row = Match::new();
        row.bind(&Term::<Any>::var("x"), Value::UnsignedInt(value))?;
        let standing = Standing::new(Some((Edition::new(edition), [0; 32])));
        row.cite_variable_standing(&Arc::from("x"), standing);
        Ok(row)
    }

    /// Rows that bind the same and come one after another are one, standing
    /// as the newest. Rows that bind another value, or serve another caller,
    /// are apart.
    #[dialog_common::test]
    fn it_keeps_a_row_a_binding() -> Result<()> {
        let mut run = Run::default();
        let mut kept = Vec::new();
        let called = row(2, 9)?.within(Arc::new(Match::new()));
        for row in [row(1, 2)?, row(1, 5)?, row(1, 3)?, row(2, 1)?, called] {
            kept.extend(run.add(row));
        }
        kept.extend(run.end());
        let said: Vec<(Option<Value>, Option<u64>)> = kept
            .iter()
            .map(|row| {
                let at = |edition| Standing::new(Some((Edition::new(edition), [0; 32])));
                let edition = row
                    .standing_of("x")
                    .and_then(|standing| (0..10).find(|edition| at(*edition) >= standing));
                (row.value_of("x").cloned(), edition)
            })
            .collect();
        let one = Some(Value::UnsignedInt(1));
        let two = Some(Value::UnsignedInt(2));
        assert_eq!(
            said,
            [(one, Some(5)), (two.clone(), Some(1)), (two, Some(9))]
        );
        Ok(())
    }
}
