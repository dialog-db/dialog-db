//! A subscription's kept answer, indexed by the entity each row is about.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

use dialog_corpus::Entity;
use dialog_query::Conclusion;

use super::Delta;

/// The answer a subscription keeps between polls, in the order a slice of
/// it has always been read in, and indexed by each row's entity
/// ([`Conclusion::this`]).
///
/// A maintained poll compares each entity it re-derived with the rows kept
/// for it. Looking those rows up by scanning the whole answer cost every
/// kept row per entity, so a change touching many entities (a list renamed,
/// and every to-do's row reads the list's name) cost the entities times the
/// rows. Through the index an entity's comparison reads that entity's rows
/// only.
///
/// The rows are held under the sequence they were kept in: a recompute
/// keeps its rows in the order it read them, and re-deriving an entity
/// drops its rows and keeps what it re-derived after every other row,
/// exactly as the list the answer was kept in before did. The slice
/// [`rows`](Self::rows) reads is built from them when it is first asked
/// for after a change.
///
/// Rows that compare equal are about the same entity (every conclusion's
/// equality counts its entity), so whether a row is kept is answered by the
/// rows kept under its own entity.
pub(super) struct Kept<T> {
    /// Every kept row, under the sequence it was kept in.
    rows: BTreeMap<u64, T>,
    /// The sequences of each entity's rows, in the order they were kept.
    entities: BTreeMap<Entity, Vec<u64>>,
    /// The sequence the next kept row is held under.
    next: u64,
    /// The rows in order, as a slice: built on the first read after a
    /// change, and dropped by the next change.
    slice: OnceLock<Vec<T>>,
    /// How many kept rows comparisons have read, for the tests that pin
    /// that a poll reads only the rows of the entities it re-derived.
    #[cfg(test)]
    pub(super) reads: AtomicUsize,
    /// How many pairs of rows comparisons have told equal or not, kept and
    /// new alike, for the tests that pin that a comparison grows with the
    /// rows it compares and not with their square.
    #[cfg(test)]
    pub(super) compared: AtomicUsize,
}

impl<T> Default for Kept<T> {
    fn default() -> Self {
        Kept {
            rows: BTreeMap::new(),
            entities: BTreeMap::new(),
            next: 0,
            slice: OnceLock::new(),
            #[cfg(test)]
            reads: AtomicUsize::new(0),
            #[cfg(test)]
            compared: AtomicUsize::new(0),
        }
    }
}

impl<T> Kept<T>
where
    T: Conclusion + PartialEq + Clone,
{
    /// Every kept row, in the order they were kept.
    pub(super) fn rows(&self) -> &[T] {
        self.slice
            .get_or_init(|| self.rows.values().cloned().collect())
    }

    /// The rows kept for `entity`, in the order they were kept.
    fn of<'k>(&'k self, entity: &Entity) -> impl Iterator<Item = &'k T> + 'k {
        self.entities
            .get(entity)
            .into_iter()
            .flatten()
            .filter_map(|sequence| self.rows.get(sequence))
            .inspect(|_| self.read())
    }

    /// Keep `row` after every row kept so far.
    fn push(&mut self, row: T) {
        let sequence = self.next;
        self.next += 1;
        self.entities
            .entry(row.this().clone())
            .or_default()
            .push(sequence);
        self.rows.insert(sequence, row);
    }

    /// Keep `rows` in place of everything kept, and say what changed: the
    /// rows of `rows` not kept before, in their order, and the rows kept
    /// before that `rows` does not hold, in the order they were kept.
    ///
    /// This is not a general linear diff. Each entity's rows are compared
    /// through [`align`](Self::align): linear when `rows` lists an entity's
    /// rows in the order they were kept, apart from one run of rows added,
    /// removed or changed in one place, as an evaluation of the same query
    /// does. Rows outside the run each scan the other side, so changes
    /// scattered through an entity's rows, or rows answered in another
    /// order, cost what scanning for every row did: the entity's rows
    /// squared. What is reported is the same either way.
    pub(super) fn replace(&mut self, rows: Vec<T>) -> Delta<T> {
        // The positions of each entity's rows in `rows`, in order.
        let mut next: BTreeMap<&Entity, Vec<usize>> = BTreeMap::new();
        for (position, row) in rows.iter().enumerate() {
            next.entry(row.this()).or_default().push(position);
        }
        // Which rows of `rows` are kept, and the sequences of the kept rows
        // `rows` does not hold.
        let mut held = vec![false; rows.len()];
        let mut gone = BTreeSet::new();
        let (mut before, mut after) = (Vec::new(), Vec::new());
        let (mut before_held, mut after_held) = (Vec::new(), Vec::new());
        for (entity, sequences) in &self.entities {
            let Some(positions) = next.get(entity) else {
                gone.extend(sequences.iter().copied());
                continue;
            };
            before.clear();
            before.extend(sequences.iter().map(|sequence| {
                self.read();
                &self.rows[sequence]
            }));
            after.clear();
            after.extend(positions.iter().map(|&position| &rows[position]));
            self.align(&before, &after, &mut before_held, &mut after_held);
            for (sequence, kept) in sequences.iter().zip(&before_held) {
                if !kept {
                    gone.insert(*sequence);
                }
            }
            for (&position, &kept) in positions.iter().zip(&after_held) {
                held[position] = kept;
            }
        }
        let asserted = rows
            .iter()
            .zip(&held)
            .filter(|(_, kept)| !**kept)
            .map(|(row, _)| row.clone())
            .collect();
        let retracted = self
            .rows
            .iter()
            .filter(|(sequence, _)| gone.contains(*sequence))
            .map(|(_, row)| row.clone())
            .collect();
        self.rows.clear();
        self.entities.clear();
        self.slice = OnceLock::new();
        for row in rows {
            self.push(row);
        }
        Delta {
            asserted,
            retracted,
        }
    }

    /// Keep `after` in place of the rows kept for `entity`, after every other
    /// row, pushing onto `asserted` each row of `after` not kept for it
    /// before and onto `retracted` each row kept for it that `after` does
    /// not hold, in the order they were kept. It compares as
    /// [`replace`](Self::replace) does, and is linear on the same
    /// condition.
    pub(super) fn rederive(
        &mut self,
        entity: &Entity,
        after: Vec<T>,
        asserted: &mut Vec<T>,
        retracted: &mut Vec<T>,
    ) {
        let before: Vec<&T> = self.of(entity).collect();
        let derived: Vec<&T> = after.iter().collect();
        let (mut before_held, mut after_held) = (Vec::new(), Vec::new());
        self.align(&before, &derived, &mut before_held, &mut after_held);
        for (row, kept) in after.iter().zip(&after_held) {
            if !kept {
                asserted.push(row.clone());
            }
        }
        for (row, kept) in before.iter().zip(&before_held) {
            if !kept {
                retracted.push((*row).clone());
            }
        }
        if let Some(sequences) = self.entities.remove(entity) {
            for sequence in sequences {
                self.rows.remove(&sequence);
            }
        }
        for row in after {
            self.push(row);
        }
        self.slice = OnceLock::new();
    }

    /// Mark in `before_held` each row of `before` equal to some row of
    /// `after`, and in `after_held` each row of `after` equal to some row
    /// of `before`: one entity's rows as they were kept and as they are
    /// now.
    ///
    /// Rows are told apart by equality alone, which a conclusion owes
    /// (a typed concept's field may be a float, with no order or hash that
    /// agrees with its equality), so a row's membership is a scan of the
    /// other side. A poll mostly keeps an entity's rows in their order and
    /// changes a few in one place: a row added to a sequence, one removed,
    /// one edited. The rows the two lists open and close with alike are
    /// paired by position, an equal pair holding both of its rows, and
    /// only the rows between are scanned for. One row added to `n` costs
    /// about `n` comparisons instead of `n` squared; changes scattered
    /// through the rows cost what scanning for each row did.
    fn align(
        &self,
        before: &[&T],
        after: &[&T],
        before_held: &mut Vec<bool>,
        after_held: &mut Vec<bool>,
    ) {
        before_held.clear();
        before_held.resize(before.len(), false);
        after_held.clear();
        after_held.resize(after.len(), false);
        let mut start = 0;
        while start < before.len() && start < after.len() && self.same(before[start], after[start])
        {
            before_held[start] = true;
            after_held[start] = true;
            start += 1;
        }
        // The pair the opening run stopped at is unequal, and is not
        // compared again.
        let unequal = start < before.len() && start < after.len();
        let compared = |b: usize, a: usize| unequal && b == start && a == start;
        let (mut b, mut a) = (before.len(), after.len());
        while b > start
            && a > start
            && !compared(b - 1, a - 1)
            && self.same(before[b - 1], after[a - 1])
        {
            b -= 1;
            a -= 1;
            before_held[b] = true;
            after_held[a] = true;
        }
        for index in start..a {
            after_held[index] = before
                .iter()
                .enumerate()
                .any(|(other, row)| !compared(other, index) && self.same(row, after[index]));
        }
        for index in start..b {
            before_held[index] = after
                .iter()
                .enumerate()
                .any(|(other, row)| !compared(index, other) && self.same(before[index], row));
        }
    }

    /// Whether `a` and `b` are equal, counted as one comparison.
    #[inline(always)]
    fn same(&self, a: &T, b: &T) -> bool {
        #[cfg(test)]
        self.compared.fetch_add(1, Ordering::Relaxed);
        a == b
    }

    /// Count one kept row read by a comparison.
    #[inline(always)]
    fn read(&self) {
        #[cfg(test)]
        self.reads.fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::Kept;
    use crate::repository::branch::subscription::Delta;
    use dialog_corpus::Entity;
    use dialog_query::Conclusion;
    use std::sync::atomic::Ordering;

    /// A row about an entity, with a value to tell its rows apart.
    #[derive(Clone, Debug, PartialEq)]
    struct Row {
        this: Entity,
        value: u32,
    }

    impl Conclusion for Row {
        fn this(&self) -> &Entity {
            &self.this
        }
    }

    /// The list the answer was kept in before it was indexed: a
    /// recompute compares and replaces the whole list, a re-derived
    /// entity filters its rows out of it and appends what it re-derived.
    #[derive(Default)]
    struct Listed(Vec<Row>);

    impl Listed {
        fn replace(&mut self, rows: Vec<Row>) -> Delta<Row> {
            let delta = Delta {
                asserted: rows
                    .iter()
                    .filter(|row| !self.0.contains(row))
                    .cloned()
                    .collect(),
                retracted: self
                    .0
                    .iter()
                    .filter(|row| !rows.contains(row))
                    .cloned()
                    .collect(),
            };
            self.0 = rows;
            delta
        }

        fn rederive(
            &mut self,
            entity: &Entity,
            after: Vec<Row>,
            asserted: &mut Vec<Row>,
            retracted: &mut Vec<Row>,
        ) {
            let before: Vec<Row> = self
                .0
                .iter()
                .filter(|row| row.this() == entity)
                .cloned()
                .collect();
            for row in &after {
                if !before.contains(row) {
                    asserted.push(row.clone());
                }
            }
            for row in &before {
                if !after.contains(row) {
                    retracted.push(row.clone());
                }
            }
            self.0.retain(|row| row.this() != entity);
            self.0.extend(after);
        }
    }

    /// Whatever recomputes and re-derivations a subscription runs, the
    /// indexed answer reads in the order the list did, and reports the
    /// same rows asserted and retracted in the same order, duplicate rows
    /// included.
    #[dialog_common::test]
    fn it_keeps_the_order_and_the_deltas_of_a_list() -> anyhow::Result<()> {
        let entities = (0..6)
            .map(|index| format!("id:entity-{index}").parse())
            .collect::<Result<Vec<Entity>, _>>()?;
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut below = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % n as u64) as usize
        };
        let mut kept = Kept::default();
        let mut listed = Listed::default();
        for round in 0..400 {
            let rows = |below: &mut dyn FnMut(usize) -> usize, entity: Option<&Entity>| {
                (0..below(5))
                    .map(|_| Row {
                        this: entity
                            .cloned()
                            .unwrap_or_else(|| entities[below(entities.len())].clone()),
                        value: below(3) as u32,
                    })
                    .collect::<Vec<Row>>()
            };
            if below(8) == 0 {
                let next = rows(&mut below, None);
                assert_eq!(
                    kept.replace(next.clone()),
                    listed.replace(next),
                    "round {round}: a recompute's delta"
                );
            } else {
                let (mut ours, mut theirs) = ((Vec::new(), Vec::new()), (Vec::new(), Vec::new()));
                for _ in 0..1 + below(3) {
                    let entity = entities[below(entities.len())].clone();
                    let after = rows(&mut below, Some(&entity));
                    kept.rederive(&entity, after.clone(), &mut ours.0, &mut ours.1);
                    listed.rederive(&entity, after, &mut theirs.0, &mut theirs.1);
                }
                assert_eq!(ours, theirs, "round {round}: a maintained poll's delta");
            }
            if below(2) == 0 {
                assert_eq!(kept.rows(), listed.0.as_slice(), "round {round}: the rows");
            }
        }
        assert_eq!(kept.rows(), listed.0.as_slice());
        Ok(())
    }

    /// Rows of one entity, valued `0..count`.
    fn rows_of(entity: &Entity, count: u32) -> Vec<Row> {
        (0..count)
            .map(|value| Row {
                this: entity.clone(),
                value,
            })
            .collect()
    }

    /// The comparisons a recompute and a re-derivation make when every
    /// row is about one entity and one row is added: `n` rows are kept,
    /// and each keeps the same `n` rows and one more.
    fn comparisons_of_one_entity(n: u32) -> anyhow::Result<(usize, usize)> {
        let entity: Entity = "id:notebook".parse()?;
        let added = rows_of(&entity, n + 1)[n as usize].clone();

        let mut kept = Kept::default();
        kept.replace(rows_of(&entity, n));
        let before = kept.compared.load(Ordering::Relaxed);
        let delta = kept.replace(rows_of(&entity, n + 1));
        let replaced = kept.compared.load(Ordering::Relaxed) - before;
        assert_eq!(delta.asserted, vec![added.clone()]);
        assert!(delta.retracted.is_empty());

        let mut kept = Kept::default();
        kept.replace(rows_of(&entity, n));
        let before = kept.compared.load(Ordering::Relaxed);
        let (mut asserted, mut retracted) = (Vec::new(), Vec::new());
        kept.rederive(
            &entity,
            rows_of(&entity, n + 1),
            &mut asserted,
            &mut retracted,
        );
        let rederived = kept.compared.load(Ordering::Relaxed) - before;
        assert_eq!(asserted, vec![added]);
        assert!(retracted.is_empty());
        Ok((replaced, rederived))
    }

    /// A subscription whose rows are all about one entity (a sequence kept
    /// under one entity's field) compares a poll's rows with the kept ones
    /// in comparisons that grow with the rows, not with their square: one
    /// row added to 128, 256 and 512 rows makes at most four comparisons
    /// a row.
    #[dialog_common::test]
    fn it_compares_the_rows_of_one_entity_in_linear_time() -> anyhow::Result<()> {
        let counts = [128, 256, 512]
            .into_iter()
            .map(|n| comparisons_of_one_entity(n).map(|count| (n, count)))
            .collect::<anyhow::Result<Vec<_>>>()?;
        for &(n, (replaced, rederived)) in &counts {
            let rows = n as usize + 1;
            assert!(
                replaced <= 4 * rows && rederived <= 4 * rows,
                "one row added to {n} rows of one entity: {replaced} comparisons \
                 to recompute and {rederived} to re-derive, more than four a row \
                 (n, (recompute, re-derive)): {counts:?}"
            );
        }
        Ok(())
    }

    /// Rows spread over entities, one each, compare in comparisons that
    /// grow with the rows.
    #[dialog_common::test]
    fn it_compares_rows_spread_over_entities_in_linear_time() -> anyhow::Result<()> {
        for n in [128u32, 512] {
            let rows = (0..=n)
                .map(|index| {
                    Ok(Row {
                        this: format!("id:entity-{index}").parse()?,
                        value: index,
                    })
                })
                .collect::<anyhow::Result<Vec<Row>>>()?;
            let mut kept = Kept::default();
            kept.replace(rows[..n as usize].to_vec());
            let before = kept.compared.load(Ordering::Relaxed);
            let delta = kept.replace(rows.clone());
            let compared = kept.compared.load(Ordering::Relaxed) - before;
            assert_eq!(delta.asserted, vec![rows[n as usize].clone()]);
            assert!(delta.retracted.is_empty());
            assert!(
                compared <= 4 * (n as usize + 1),
                "{n} rows over as many entities: {compared} comparisons"
            );
        }
        Ok(())
    }
}
