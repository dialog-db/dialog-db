//! A subscription's kept answer, indexed by the entity each row is about.

use std::collections::{BTreeMap, BTreeSet, HashMap};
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
    /// Whether what is reported counts equal rows ([`count`](Self::count)).
    counted: bool,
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
            counted: false,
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
    /// Report every row that comes or goes from now, also where another
    /// equal to it stands: a value held twice and then once has one row
    /// retracted. Otherwise a change says whether a value is held at all,
    /// and that one says nothing.
    ///
    /// A fold needs this. It is told every row of the first answer, equal
    /// ones each, and takes away one for each it is told is gone.
    pub(super) fn count(&mut self) {
        self.counted = true;
    }

    /// Every kept row, in the order they were kept.
    pub(super) fn rows(&self) -> &[T] {
        self.slice
            .get_or_init(|| self.rows.values().cloned().collect())
    }

    /// How many entities the kept rows are about.
    pub(super) fn entities(&self) -> usize {
        self.entities.len()
    }

    /// Whether no row is kept.
    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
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
    /// Each entity's rows are compared through [`align`](Self::align).
    /// Rows that give a [fingerprint](Conclusion::fingerprint) are compared
    /// in linear time in whatever order `rows` lists them. Rows that give
    /// none are compared in linear time only where `rows` lists them in
    /// the order they were kept, apart from one run of rows added, removed
    /// or changed in one place; elsewhere each scans its entity's rows,
    /// and an entity's rows cost their square, as they did before. No
    /// order is relied on for what is reported, which is the same either
    /// way.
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

    /// Mark the rows that one entity's comparison finds on both sides: each
    /// with one of the other side where equal rows are
    /// [counted](Self::count), and with any otherwise.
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
        if self.counted {
            self.pair(before, after, before_held, after_held);
        } else {
            self.look(before, after, before_held, after_held);
        }
    }

    /// Mark in `before_held` and `after_held` as many equal rows on one
    /// side as on the other, each paired with one.
    ///
    /// The rows the two lists open and close with alike are paired by
    /// position, as [`look`](Self::look) does. Those between are paired
    /// through their fingerprints, a row leaving its fingerprint's list once
    /// it is paired: about one comparison a row in any order, however many
    /// are equal. Rows that give no fingerprint are compared with each left.
    fn pair(&self, before: &[&T], after: &[&T], before_held: &mut [bool], after_held: &mut [bool]) {
        let mut start = 0;
        while start < before.len() && start < after.len() && self.same(before[start], after[start])
        {
            before_held[start] = true;
            after_held[start] = true;
            start += 1;
        }
        let (mut b, mut a) = (before.len(), after.len());
        while b > start && a > start && self.same(before[b - 1], after[a - 1]) {
            b -= 1;
            a -= 1;
            before_held[b] = true;
            after_held[a] = true;
        }
        if b == start || a == start {
            return;
        }
        if (b - start).min(a - start) <= SCANNED {
            for index in start..a {
                let found = (start..b)
                    .find(|&other| !before_held[other] && self.same(before[other], after[index]));
                if let Some(other) = found {
                    before_held[other] = true;
                    after_held[index] = true;
                }
            }
            return;
        }
        let mut prints = Prints::of(&before[start..b]);
        for index in start..a {
            let row = after[index];
            let found = prints.take(row, |other| self.same(before[start + other], row));
            if let Some(other) = found {
                before_held[start + other] = true;
                after_held[index] = true;
            }
        }
    }

    /// Mark in `before_held` each row of `before` equal to some row of
    /// `after`, and in `after_held` each row of `after` equal to some row
    /// of `before`: one entity's rows as they were kept and as they are
    /// now.
    ///
    /// The rows the two lists open and close with alike are paired by
    /// position first, an equal pair holding both of its rows: that costs
    /// a comparison a row, and when a poll answers an entity's rows in the
    /// order they were kept apart from one change, it is all there is to
    /// do. No poll is owed that order, so the rows between are then looked
    /// for on the whole other side, among the rows of their fingerprint
    /// (equal rows give one, see [`Conclusion::fingerprint`]): about one
    /// comparison a row in any order. A conclusion that gives no
    /// fingerprint (a typed concept may hold a float, whose equality no
    /// hash agrees with) is compared with each row that gives none.
    fn look(&self, before: &[&T], after: &[&T], before_held: &mut [bool], after_held: &mut [bool]) {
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
        // The rows between are looked for on the whole other side: through
        // its fingerprints when there are more than a few to look for, by
        // a scan otherwise.
        let looked = |count: usize| count > SCANNED;
        let before_prints = looked(a - start).then(|| Prints::of(before));
        let after_prints = looked(b - start).then(|| Prints::of(after));
        for index in start..a {
            let row = after[index];
            after_held[index] = match &before_prints {
                Some(prints) => prints
                    .like(row)
                    .any(|other| !compared(other, index) && self.same(before[other], row)),
                None => before
                    .iter()
                    .enumerate()
                    .any(|(other, kept)| !compared(other, index) && self.same(kept, row)),
            };
        }
        for index in start..b {
            let row = before[index];
            before_held[index] = match &after_prints {
                Some(prints) => prints
                    .like(row)
                    .any(|other| !compared(index, other) && self.same(row, after[other])),
                None => after
                    .iter()
                    .enumerate()
                    .any(|(other, new)| !compared(index, other) && self.same(row, new)),
            };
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

/// How many of one entity's rows between the run a poll shares with the
/// kept ones are looked for by scanning the other side; more are looked
/// for by their fingerprints. A scan reads the other side's rows once
/// each, as hashing them would.
const SCANNED: usize = 2;

/// The positions of one entity's rows, under the fingerprint each gives.
struct Prints(HashMap<Option<u64>, Vec<usize>>);

impl Prints {
    fn of<T: Conclusion>(rows: &[&T]) -> Self {
        let mut prints: HashMap<Option<u64>, Vec<usize>> = HashMap::new();
        for (position, row) in rows.iter().enumerate() {
            prints.entry(row.fingerprint()).or_default().push(position);
        }
        Prints(prints)
    }

    /// The positions of the rows that may equal `row`: those that give its
    /// fingerprint, since equal rows give one fingerprint (and rows that
    /// give none are compared with each other).
    fn like<'p, T: Conclusion>(&'p self, row: &T) -> impl Iterator<Item = usize> + 'p {
        self.0
            .get(&row.fingerprint())
            .into_iter()
            .flatten()
            .copied()
    }

    /// Take out the position of a row that may equal `row` and for which
    /// `equal` holds. The last is asked first, so taking it moves no other.
    fn take<T: Conclusion>(&mut self, row: &T, equal: impl Fn(usize) -> bool) -> Option<usize> {
        let positions = self.0.get_mut(&row.fingerprint())?;
        let at = positions.iter().rposition(|&other| equal(other))?;
        Some(positions.swap_remove(at))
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
    use std::hash::{DefaultHasher, Hash, Hasher};
    use std::sync::atomic::Ordering;

    /// The fingerprint a [`Row`] gives.
    #[derive(Clone, Copy, Debug)]
    enum Print {
        /// None: its rows are compared with each.
        Unprinted,
        /// A hash of its entity and value.
        Exact,
        /// One for every row: every row collides with every other.
        Colliding,
    }

    /// A row about an entity, with a value to tell its rows apart, and
    /// the fingerprint it gives, which its equality does not read.
    #[derive(Clone, Debug)]
    struct Row {
        this: Entity,
        value: u32,
        print: Print,
    }

    impl PartialEq for Row {
        fn eq(&self, other: &Self) -> bool {
            self.this == other.this && self.value == other.value
        }
    }

    impl Conclusion for Row {
        fn this(&self) -> &Entity {
            &self.this
        }

        fn fingerprint(&self) -> Option<u64> {
            match self.print {
                Print::Unprinted => None,
                Print::Exact => {
                    let mut hasher = DefaultHasher::new();
                    self.this.hash(&mut hasher);
                    self.value.hash(&mut hasher);
                    Some(hasher.finish())
                }
                Print::Colliding => Some(0),
            }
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
    /// included: rows with no fingerprint, an exact one, and one that
    /// collides with every row.
    #[dialog_common::test]
    fn it_keeps_the_order_and_the_deltas_of_a_list() -> anyhow::Result<()> {
        for print in [Print::Unprinted, Print::Exact, Print::Colliding] {
            keeps_the_order_and_the_deltas_of_a_list(print)?;
        }
        Ok(())
    }

    fn keeps_the_order_and_the_deltas_of_a_list(print: Print) -> anyhow::Result<()> {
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
                        print,
                    })
                    .collect::<Vec<Row>>()
            };
            if below(8) == 0 {
                let next = rows(&mut below, None);
                assert_eq!(
                    kept.replace(next.clone()),
                    listed.replace(next),
                    "{print:?} round {round}: a recompute's delta"
                );
            } else {
                let (mut ours, mut theirs) = ((Vec::new(), Vec::new()), (Vec::new(), Vec::new()));
                for _ in 0..1 + below(3) {
                    let entity = entities[below(entities.len())].clone();
                    let after = rows(&mut below, Some(&entity));
                    kept.rederive(&entity, after.clone(), &mut ours.0, &mut ours.1);
                    listed.rederive(&entity, after, &mut theirs.0, &mut theirs.1);
                }
                assert_eq!(
                    ours, theirs,
                    "{print:?} round {round}: a maintained poll's delta"
                );
            }
            if below(2) == 0 {
                assert_eq!(
                    kept.rows(),
                    listed.0.as_slice(),
                    "{print:?} round {round}: the rows"
                );
            }
        }
        assert_eq!(kept.rows(), listed.0.as_slice());
        Ok(())
    }

    /// Counting, the rows reported gone and come are those that bring the
    /// rows kept to the ones a poll answers, equal ones each: no more of
    /// them, and in the order the two lists hold them. Whatever the
    /// fingerprints.
    #[dialog_common::test]
    fn it_reports_each_of_equal_rows_when_it_counts() -> anyhow::Result<()> {
        /// `from` less a row for each equal one in `without`, sorted.
        fn less(from: &[Row], without: &[Row]) -> Vec<u32> {
            let mut left: Vec<u32> = from.iter().map(|row| row.value).collect();
            for row in without {
                if let Some(at) = left.iter().position(|value| *value == row.value) {
                    left.swap_remove(at);
                }
            }
            left.sort();
            left
        }
        let entity: Entity = "id:page".parse()?;
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut below = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % n as u64) as usize
        };
        for print in [Print::Unprinted, Print::Exact, Print::Colliding] {
            let (mut replaced, mut rederived) = (Kept::default(), Kept::default());
            replaced.count();
            rederived.count();
            let mut before: Vec<Row> = Vec::new();
            for round in 0..2_000 {
                let next: Vec<Row> = (0..below(9))
                    .map(|_| Row {
                        this: entity.clone(),
                        value: below(3) as u32,
                        print,
                    })
                    .collect();
                let (gone, come) = (less(&before, &next), less(&next, &before));
                let whole = replaced.replace(next.clone());
                let mut part = Delta {
                    asserted: Vec::new(),
                    retracted: Vec::new(),
                };
                rederived.rederive(
                    &entity,
                    next.clone(),
                    &mut part.asserted,
                    &mut part.retracted,
                );
                assert_eq!(whole, part, "{print:?} round {round}");
                assert_eq!(less(&whole.retracted, &[]), gone, "{print:?} round {round}");
                assert_eq!(less(&whole.asserted, &[]), come, "{print:?} round {round}");
                assert_eq!(replaced.rows(), next.as_slice());
                before = next;
            }
        }
        Ok(())
    }

    /// Counting costs about one comparison a row as well, in any order, also
    /// where most of the rows are equal.
    #[dialog_common::test]
    fn it_counts_equal_rows_of_one_entity_in_linear_time() -> anyhow::Result<()> {
        let entity: Entity = "id:page".parse()?;
        for distinct in [1, 2, 16, 512] {
            for n in [128u32, 512] {
                let rows = |count: u32| -> Vec<Row> {
                    let mut rows = rows_of(&entity, count, Print::Exact);
                    rows.iter_mut().for_each(|row| row.value %= distinct);
                    rows
                };
                let mut kept = Kept::default();
                kept.count();
                kept.replace(rows(n));
                let before = kept.compared.load(Ordering::Relaxed);
                let delta = kept.replace(shuffled(rows(n - 5)));
                let compared = kept.compared.load(Ordering::Relaxed) - before;
                assert_eq!((delta.asserted.len(), delta.retracted.len()), (0, 5));
                assert!(
                    compared <= 2 * n as usize,
                    "{n} rows, {distinct} of them distinct: {compared} comparisons"
                );
            }
        }
        Ok(())
    }

    /// Rows of one entity, valued `0..count`, giving `print`.
    fn rows_of(entity: &Entity, count: u32, print: Print) -> Vec<Row> {
        (0..count)
            .map(|value| Row {
                this: entity.clone(),
                value,
                print,
            })
            .collect()
    }

    /// `rows` in an order no poll keeps: a fixed shuffle.
    fn shuffled(mut rows: Vec<Row>) -> Vec<Row> {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        for index in (1..rows.len()).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            rows.swap(index, (state % (index as u64 + 1)) as usize);
        }
        rows
    }

    /// The comparisons a recompute and a re-derivation make when every
    /// row is about one entity and one row is added: `n` rows giving
    /// `print` are kept, and each keeps the same `n` rows and one more,
    /// in the order kept or `shuffle`d.
    fn comparisons_of_one_entity(
        n: u32,
        print: Print,
        shuffle: bool,
    ) -> anyhow::Result<(usize, usize)> {
        let entity: Entity = "id:notebook".parse()?;
        let added = rows_of(&entity, n + 1, print)[n as usize].clone();
        let next = || {
            let rows = rows_of(&entity, n + 1, print);
            if shuffle { shuffled(rows) } else { rows }
        };

        let mut kept = Kept::default();
        kept.replace(rows_of(&entity, n, print));
        let before = kept.compared.load(Ordering::Relaxed);
        let delta = kept.replace(next());
        let replaced = kept.compared.load(Ordering::Relaxed) - before;
        assert_eq!(delta.asserted, vec![added.clone()]);
        assert!(delta.retracted.is_empty());
        assert_eq!(kept.rows(), next().as_slice());

        let mut kept = Kept::default();
        kept.replace(rows_of(&entity, n, print));
        let before = kept.compared.load(Ordering::Relaxed);
        let (mut asserted, mut retracted) = (Vec::new(), Vec::new());
        kept.rederive(&entity, next(), &mut asserted, &mut retracted);
        let rederived = kept.compared.load(Ordering::Relaxed) - before;
        assert_eq!(asserted, vec![added]);
        assert!(retracted.is_empty());
        assert_eq!(kept.rows(), next().as_slice());
        Ok((replaced, rederived))
    }

    /// The comparisons of one row added to 128, 256 and 512 rows of one
    /// entity, at most four a row.
    fn assert_linear(print: Print, shuffle: bool) -> anyhow::Result<()> {
        let counts = [128, 256, 512]
            .into_iter()
            .map(|n| comparisons_of_one_entity(n, print, shuffle).map(|count| (n, count)))
            .collect::<anyhow::Result<Vec<_>>>()?;
        for &(n, (replaced, rederived)) in &counts {
            let rows = n as usize + 1;
            assert!(
                replaced <= 4 * rows && rederived <= 4 * rows,
                "{print:?}, shuffled {shuffle}: one row added to {n} rows of one \
                 entity: {replaced} comparisons to recompute and {rederived} to \
                 re-derive, more than four a row (n, (recompute, re-derive)): {counts:?}"
            );
        }
        Ok(())
    }

    /// A subscription whose rows are all about one entity (a sequence kept
    /// under one entity's field) compares a poll's rows with the kept ones
    /// in comparisons that grow with the rows, not with their square, in
    /// whatever order the poll answers them, when they give fingerprints.
    #[dialog_common::test]
    fn it_compares_fingerprinted_rows_of_one_entity_in_linear_time_in_any_order()
    -> anyhow::Result<()> {
        assert_linear(Print::Exact, false)?;
        assert_linear(Print::Exact, true)
    }

    /// Rows with no fingerprint that a poll answers in the order they were
    /// kept, apart from one row added, are compared in linear time too.
    #[dialog_common::test]
    fn it_compares_unprinted_rows_of_one_entity_answered_in_order_in_linear_time()
    -> anyhow::Result<()> {
        assert_linear(Print::Unprinted, false)
    }

    /// A row with no fingerprint is told kept by its own equality: a
    /// typed row holding an `f64`, whose `0.0` equals `-0.0` and whose
    /// `NaN` equals nothing, keeps exactly the rows that equality keeps.
    #[dialog_common::test]
    fn it_compares_a_row_with_no_fingerprint_by_its_own_equality() -> anyhow::Result<()> {
        #[derive(Clone, Debug, PartialEq)]
        struct Measured {
            this: Entity,
            value: f64,
        }

        impl Conclusion for Measured {
            fn this(&self) -> &Entity {
                &self.this
            }
        }

        let entity: Entity = "id:gauge".parse()?;
        let row = |value: f64| Measured {
            this: entity.clone(),
            value,
        };
        let kept_rows: Vec<Measured> = [1.0, f64::NAN, 0.0, 4.0, 5.0, 6.0]
            .into_iter()
            .map(row)
            .collect();
        let next: Vec<Measured> = [6.0, f64::NAN, -0.0, 1.0, 2.0, 5.0, 4.0]
            .into_iter()
            .map(row)
            .collect();

        let mut kept = Kept::default();
        kept.replace(kept_rows.clone());
        let delta = kept.replace(next.clone());
        let values = |rows: &[Measured]| {
            rows.iter()
                .map(|row| row.value.to_bits())
                .collect::<Vec<_>>()
        };
        assert_eq!(values(&delta.asserted), values(&[row(f64::NAN), row(2.0)]));
        assert_eq!(values(&delta.retracted), values(&[row(f64::NAN)]));

        let mut kept = Kept::default();
        kept.replace(kept_rows);
        let (mut asserted, mut retracted) = (Vec::new(), Vec::new());
        kept.rederive(&entity, next, &mut asserted, &mut retracted);
        assert_eq!(values(&asserted), values(&[row(f64::NAN), row(2.0)]));
        assert_eq!(values(&retracted), values(&[row(f64::NAN)]));
        Ok(())
    }

    /// Rows spread over entities, one each, compare one comparison a row,
    /// with fingerprints or without.
    #[dialog_common::test]
    fn it_compares_rows_spread_over_entities_in_linear_time() -> anyhow::Result<()> {
        for print in [Print::Unprinted, Print::Exact] {
            for n in [128u32, 512] {
                let rows = (0..=n)
                    .map(|index| {
                        Ok(Row {
                            this: format!("id:entity-{index}").parse()?,
                            value: index,
                            print,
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
                    compared <= n as usize,
                    "{print:?}: {n} rows over as many entities: {compared} comparisons"
                );
            }
        }
        Ok(())
    }
}
