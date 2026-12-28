//! The key ranges a scoped difference is confined to, sorted and disjoint.

use std::borrow::Cow;
use std::iter;
use std::mem;
use std::ops::RangeInclusive;
use std::slice;

use crate::Key;

/// The ranges a scoped difference keeps, sorted by start and merged where
/// they overlap, so a key or a node's span is tested against the one or two
/// ranges it could meet, found by search, rather than against every range of
/// the scope.
///
/// A subscription's cover holds a range per entity it read, so its scope can
/// hold tens of thousands of ranges while the difference it gates is one
/// changed fact. Every frontier node of every pass, every buffered op and
/// every changed entry is tested against the scope, so a test that walks the
/// ranges costs the number of ranges times all of those: the work of a
/// difference grew with the square of the subscription's answer.
///
/// A scope is either a list of ranges or a union of [`KeyRanges`]. A range
/// whose start sorts after its end holds no key and is left out. A list
/// already sorted and disjoint is borrowed, not copied. A union of sets is
/// borrowed as it is: building it touches none of their ranges, so a scope
/// over a cover of any size costs the same to build and to drop. A key's
/// [`Ord`] agrees with the order of its bytes, so the ranges sorted by key
/// are sorted by bytes, which is what they are tested against.
#[derive(Clone, Debug)]
pub(crate) enum Scope<'s, K: Key> {
    /// Ranges given as a list, sorted and merged.
    Ranges(Cow<'s, [RangeInclusive<K>]>),
    /// The union of sets that are each sorted and disjoint already.
    Sets(&'s [&'s KeyRanges<K>]),
}

impl<'s, K: Key> Scope<'s, K> {
    /// The scope of `ranges`, in any order, overlapping or not.
    pub(crate) fn new(ranges: &'s [RangeInclusive<K>]) -> Self {
        built(ranges.len());
        let ordered = ranges.iter().all(|range| range.start() <= range.end())
            && ranges
                .windows(2)
                .all(|pair| pair[0].end() < pair[1].start());
        if ordered {
            return Scope::Ranges(Cow::Borrowed(ranges));
        }
        let mut sorted: Vec<RangeInclusive<K>> = ranges
            .iter()
            .filter(|range| range.start() <= range.end())
            .cloned()
            .collect();
        sorted.sort_by(|one, other| one.start().cmp(other.start()));
        let mut merged: Vec<RangeInclusive<K>> = Vec::with_capacity(sorted.len());
        for range in sorted {
            match merged.last_mut() {
                Some(last) if range.start() <= last.end() => {
                    if range.end() > last.end() {
                        *last = last.start().clone()..=range.end().clone();
                    }
                }
                _ => merged.push(range),
            }
        }
        Scope::Ranges(Cow::Owned(merged))
    }

    /// The scope of the union of `sets`, borrowed: nothing is copied or
    /// checked, since each set keeps itself sorted and disjoint.
    pub(crate) fn sets(sets: &'s [&'s KeyRanges<K>]) -> Self {
        Scope::Sets(sets)
    }

    /// Whether `key` falls inside a range: inside the last range that starts
    /// at or before it, the only one that can hold it.
    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        match self {
            Scope::Ranges(ranges) => {
                let at = ranges.partition_point(|range| {
                    probed();
                    range.start().as_ref() <= key
                });
                at > 0 && {
                    probed();
                    key <= ranges[at - 1].end().as_ref()
                }
            }
            Scope::Sets(sets) => sets.iter().any(|set| set.contains(key)),
        }
    }

    /// Whether the span from `lower` (inclusive) to `upper` (exclusive, or
    /// open above when `None`) meets a range. The first range that ends at or
    /// after `lower` is the only one to check: every range before it ends
    /// below the span, and every one after it starts after it does.
    pub(crate) fn intersects(&self, lower: &[u8], upper: Option<&[u8]>) -> bool {
        match self {
            Scope::Ranges(ranges) => {
                let at = ranges.partition_point(|range| {
                    probed();
                    range.end().as_ref() < lower
                });
                ranges.get(at).is_some_and(|range| {
                    probed();
                    upper.is_none_or(|upper| upper > range.start().as_ref())
                })
            }
            Scope::Sets(sets) => sets.iter().any(|set| set.intersects(lower, upper)),
        }
    }
}

/// A set of inclusive key ranges kept sorted and disjoint as ranges are
/// added: a range that overlaps others is merged with them, and one that a
/// range already holds changes nothing. Testing a key or a span is a binary
/// search, as it is over a sorted slice, and a scoped difference over
/// sets ([`differentiate_covered`](crate::PersistentTree::differentiate_covered))
/// borrows them without copying a range.
///
/// The ranges are one sorted list, as a cover is searched once per node, op
/// and entry a difference walks, far more often than it grows. Past [`RUN`] of
/// them it is cut into runs, and adding one shifts those after it in its run
/// alone: the read of a live query may record millions, each before most of
/// those it recorded. One the set holds already is a search alone.
///
/// Ranges are compared by the bytes of their keys, which agree with the
/// keys' [`Ord`].
#[derive(Clone, Debug)]
pub struct KeyRanges<K> {
    held: Held<K>,
}

/// The ranges of a [`KeyRanges`], in order. Nearly every set is a few, which a
/// search finds with no look at how they are held but one.
#[derive(Clone, Debug)]
enum Held<K> {
    /// Up to [`RUN`] of them.
    Few(Vec<RangeInclusive<K>>),
    /// Two runs or more, each of 1 to [`RUN`].
    Many(Vec<Vec<RangeInclusive<K>>>),
}

/// The most ranges of a [`KeyRanges`] that lie in one run.
const RUN: usize = 256;

/// Where a range is, or would be put, in a [`KeyRanges`]: which run, and where
/// in it. The end of many is the first place of the run after the last.
type Place = (usize, usize);

impl<K> Default for KeyRanges<K> {
    fn default() -> Self {
        KeyRanges {
            held: Held::Few(Vec::new()),
        }
    }
}

impl<K: Key> KeyRanges<K> {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add `range`, merged with every range it overlaps. Returns whether the
    /// set changed: `false` when a range held already contains it, or when it
    /// holds no key (its start sorts after its end).
    pub fn insert(&mut self, range: RangeInclusive<K>) -> bool {
        if self.contains_range(&range) {
            return false;
        }
        let (start, end) = range.into_inner();
        // The ranges it overlaps: from the first that ends at or after its
        // start to the last that starts at or before its end.
        let from = self.place(|held| held.end().as_ref() < start.as_ref());
        let to = self.place(|held| held.start().as_ref() <= end.as_ref());
        if from == to {
            self.put(from, start..=end);
            return true;
        }
        let held = &self.runs()[from.0][from.1];
        let start = match held.start().as_ref() < start.as_ref() {
            true => held.start().clone(),
            false => start,
        };
        let last = self.preceding(to).expect("it overlaps one before `to`");
        let end = match last.end().as_ref() > end.as_ref() {
            true => last.end().clone(),
            false => end,
        };
        self.runs_mut()[from.0][from.1] = start..=end;
        self.remove((from.0, from.1 + 1), to);
        true
    }

    /// Add every range of `other`, as [`insert`](Self::insert)ing each does.
    /// Returns whether the set changed.
    pub fn merge(&mut self, other: &Self) -> bool {
        let mut changed = false;
        for range in other.runs().iter().flatten() {
            changed |= self.insert(range.clone());
        }
        changed
    }

    /// Whether every range of `other` is in one held here.
    pub fn contains_all(&self, other: &Self) -> bool {
        let mut ranges = other.runs().iter().flatten();
        ranges.all(|range| self.contains_range(range))
    }

    /// The runs the ranges lie in: a few are one, which may be empty.
    fn runs(&self) -> &[Vec<RangeInclusive<K>>] {
        match &self.held {
            Held::Few(ranges) => slice::from_ref(ranges),
            Held::Many(runs) => runs,
        }
    }

    /// [`runs`](Self::runs), to change what they hold.
    fn runs_mut(&mut self) -> &mut [Vec<RangeInclusive<K>>] {
        match &mut self.held {
            Held::Few(ranges) => slice::from_mut(ranges),
            Held::Many(runs) => runs,
        }
    }

    /// The place of the first range that is not `before`, as those are that
    /// come first.
    fn place(&self, before: impl Fn(&RangeInclusive<K>) -> bool) -> Place {
        match &self.held {
            Held::Few(ranges) => (0, ranges.partition_point(before)),
            Held::Many(runs) => {
                let run = runs.partition_point(|run| run.last().is_some_and(&before));
                let at = runs.get(run).map(|run| run.partition_point(&before));
                (run, at.unwrap_or_default())
            }
        }
    }

    /// The range before `place`.
    fn preceding(&self, (run, at): Place) -> Option<&RangeInclusive<K>> {
        let runs = self.runs();
        match at.checked_sub(1) {
            Some(at) => runs[run].get(at),
            None => runs[..run].last()?.last(),
        }
    }

    /// Put `range`, which overlaps none held, at `place`.
    fn put(&mut self, (run, at): Place, range: RangeInclusive<K>) {
        // Past the last run it goes to the end of that one.
        let last = self.runs().len() - 1;
        let (run, at) = match run > last {
            true => (last, self.runs()[last].len()),
            false => (run, at),
        };
        let ranges = &mut self.runs_mut()[run];
        ranges.insert(at, range);
        if ranges.len() <= RUN {
            return;
        }
        // One added at the end leaves the run before it full: ranges are
        // often recorded in order.
        let rest = ranges.split_off(if at == RUN { RUN } else { RUN / 2 });
        match &mut self.held {
            Held::Few(ranges) => self.held = Held::Many(vec![mem::take(ranges), rest]),
            Held::Many(runs) => runs.insert(run + 1, rest),
        }
    }

    /// Remove the ranges from `from` up to `to`.
    fn remove(&mut self, from: Place, to: Place) {
        if from.0 == to.0 {
            if let Some(ranges) = self.runs_mut().get_mut(from.0) {
                ranges.drain(from.1..to.1);
            }
            return;
        }
        let Held::Many(runs) = &mut self.held else {
            return;
        };
        if let Some(run) = runs.get_mut(to.0) {
            run.drain(..to.1);
        }
        runs[from.0].truncate(from.1);
        let emptied = from.0 + usize::from(from.1 > 0);
        runs.drain(emptied..to.0);
        if runs.len() < 2 {
            self.held = Held::Few(runs.pop().unwrap_or_default());
        }
    }

    /// Whether a range held contains every key of `range`: whether
    /// [`insert`](Self::insert)ing it would change nothing. A range that
    /// holds no key is contained.
    pub fn contains_range(&self, range: &RangeInclusive<K>) -> bool {
        range.start().as_ref() > range.end().as_ref()
            || self
                .before(range.start().as_ref())
                .is_some_and(|held| held.end().as_ref() >= range.end().as_ref())
    }

    /// Remove every range that lies wholly inside `within`, leaving any that
    /// reaches past it. Returns how many were removed.
    pub fn remove_within(&mut self, within: &RangeInclusive<K>) -> usize {
        let (lower, upper) = (within.start().as_ref(), within.end().as_ref());
        let from = self.place(|held| held.start().as_ref() < lower);
        // Disjoint and sorted, so the ranges inside are the run from `from`
        // up to the first that ends past `within`.
        let to = self.place(|held| held.end().as_ref() <= upper).max(from);
        let held = self.len();
        self.remove(from, to);
        held - self.len()
    }

    /// The range that starts at or before `key`: the only one that can hold
    /// it.
    fn before(&self, key: &[u8]) -> Option<&RangeInclusive<K>> {
        last_before(self.near(key), key)
    }

    /// The run that holds the last range that starts at or before `key`,
    /// where one does.
    #[inline(always)]
    fn near(&self, key: &[u8]) -> &[RangeInclusive<K>] {
        match &self.held {
            Held::Few(ranges) => ranges,
            Held::Many(runs) => run_near(runs, key),
        }
    }

    /// Whether `key` falls inside a range. Asked of every node and entry a
    /// difference walks, so it is written out where it is asked, but for the
    /// search among many runs.
    #[inline(always)]
    pub fn contains(&self, key: &[u8]) -> bool {
        last_before(self.near(key), key).is_some_and(|held| {
            probed();
            key <= held.end().as_ref()
        })
    }

    /// Whether the span from `lower` (inclusive) to `upper` (exclusive, or
    /// open above when `None`) meets a range: the first range that ends at or
    /// after `lower`, when it starts below `upper`.
    pub fn intersects(&self, lower: &[u8], upper: Option<&[u8]>) -> bool {
        let below = |held: &RangeInclusive<K>| {
            probed();
            held.end().as_ref() < lower
        };
        let ranges = match &self.held {
            Held::Few(ranges) => ranges,
            Held::Many(runs) => {
                let run = runs.partition_point(|run| run.last().is_some_and(below));
                match runs.get(run) {
                    Some(run) => run,
                    None => return false,
                }
            }
        };
        let at = ranges.partition_point(below);
        ranges.get(at).is_some_and(|held| {
            probed();
            upper.is_none_or(|upper| upper > held.start().as_ref())
        })
    }

    /// Whether a range held contains every key from `start` to `end`.
    pub fn contains_span(&self, start: &K, end: &K) -> bool {
        self.before(start.as_ref())
            .is_some_and(|held| held.end().as_ref() >= end.as_ref())
    }

    /// The span of each run of ranges that start in one `region`, from the
    /// start of the first to the end of the last. Regions follow the order of
    /// the keys, so a set of any size costs a search for each region it
    /// meets.
    pub fn spans(&self, region: impl Fn(&K) -> u8) -> impl Iterator<Item = (&K, &K)> {
        let mut next = (0, 0);
        iter::from_fn(move || {
            let first = self.runs().get(next.0)?.get(next.1)?;
            let at = region(first.start());
            next = self.place(|held| region(held.start()) <= at);
            Some((first.start(), self.preceding(next)?.end()))
        })
    }

    /// The ranges, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &K)> {
        let ranges = self.runs().iter().flatten();
        ranges.map(|range| (range.start(), range.end()))
    }

    /// How many ranges the set holds.
    pub fn len(&self) -> usize {
        self.runs().iter().map(Vec::len).sum()
    }

    /// Whether the set holds no range.
    pub fn is_empty(&self) -> bool {
        self.runs()[0].is_empty()
    }
}

/// Whether `range` starts at or before `key`.
fn starts<K: Key>(range: &RangeInclusive<K>, key: &[u8]) -> bool {
    probed();
    range.start().as_ref() <= key
}

/// The last of `runs` whose first range starts at or before `key`, or the
/// first where none does.
#[cold]
#[inline(never)]
fn run_near<'r, K: Key>(runs: &'r [Vec<RangeInclusive<K>>], key: &[u8]) -> &'r [RangeInclusive<K>] {
    let after = runs.partition_point(|run| run.first().is_some_and(|range| starts(range, key)));
    &runs[after.saturating_sub(1)]
}

/// The last of `ranges` that starts at or before `key`.
#[inline(always)]
fn last_before<'r, K: Key>(
    ranges: &'r [RangeInclusive<K>],
    key: &[u8],
) -> Option<&'r RangeInclusive<K>> {
    let at = ranges.partition_point(|range| starts(range, key));
    at.checked_sub(1).map(|at| &ranges[at])
}

/// Count one comparison of a key or a span against a scope range, for the
/// tests that pin how the work of a scoped difference grows with its scope.
#[inline(always)]
pub(crate) fn probed() {
    #[cfg(any(test, feature = "helpers"))]
    probes::COUNT.with(|count| count.set(count.get() + 1));
}

/// Count `ranges` ranges a scope was built from: each is checked for order,
/// and copied when it is not, so building a scope from a list costs its
/// length however few of its ranges the difference then meets.
#[inline(always)]
fn built(ranges: usize) {
    #[cfg(any(test, feature = "helpers"))]
    probes::BUILT.with(|count| count.set(count.get() + ranges));
    #[cfg(not(any(test, feature = "helpers")))]
    let _ = ranges;
}

/// How many scope ranges this thread has compared a key or a span against,
/// and how many it has built scopes from. Per thread, so tests running side
/// by side do not see each other's work.
#[cfg(any(test, feature = "helpers"))]
pub(crate) mod probes {
    use std::cell::Cell;

    thread_local! {
        pub(crate) static COUNT: Cell<usize> = const { Cell::new(0) };
        pub(crate) static BUILT: Cell<usize> = const { Cell::new(0) };
    }

    /// The comparisons so far on this thread.
    pub(crate) fn count() -> usize {
        COUNT.with(Cell::get)
    }

    /// The ranges scopes were built from so far on this thread.
    pub(crate) fn built() -> usize {
        BUILT.with(Cell::get)
    }
}

#[cfg(test)]
mod tests {
    use super::{Held, KeyRanges, RUN, Scope};

    fn key(n: u32) -> [u8; 4] {
        n.to_be_bytes()
    }

    /// Each region's span reaches from the first key a range holds there to the
    /// last, and a set contains the spans of its ranges alone.
    #[dialog_common::test]
    fn it_spans_the_ranges_of_each_region() {
        let mut set = KeyRanges::new();
        assert_eq!(set.spans(|_| 0).count(), 0);
        for (start, end) in [(12, 14), (17, 18), (31, 33), (55, 72), (74, 75)] {
            set.insert(key(start)..=key(end));
        }
        let ten = |key: &[u8; 4]| key[3] / 10;
        let spans = [(12, 18), (31, 33), (55, 72), (74, 75)];
        let spans = spans.map(|(start, end)| (key(start), key(end)));
        let found = set.spans(ten).map(|(start, end)| (*start, *end));
        assert_eq!(found.collect::<Vec<_>>(), spans);
        assert!(set.contains_span(&key(56), &key(72)));
        assert!(!set.contains_span(&key(12), &key(18)));
        assert!(!set.contains_span(&key(1), &key(2)));
    }

    /// A scope answers as the plain list of its ranges does, whatever order
    /// and overlap the ranges come in, including ranges that hold nothing.
    #[dialog_common::test]
    fn it_answers_as_its_ranges_do() {
        let raw = vec![
            key(40)..=key(50),
            key(10)..=key(20),
            key(15)..=key(30),
            key(60)..=key(60),
            key(90)..=key(80),
            key(45)..=key(55),
        ];
        let scope = Scope::new(&raw);
        let plain_contains = |at: u32| {
            raw.iter()
                .any(|range| range.start() <= range.end() && range.contains(&key(at)))
        };
        for at in 0..100u32 {
            assert_eq!(scope.contains(&key(at)), plain_contains(at), "key {at}");
        }
        for lower in 0..100u32 {
            let plain = |upper: Option<u32>| {
                raw.iter().any(|range| {
                    range.start() <= range.end()
                        && key(lower) <= *range.end()
                        && upper.is_none_or(|upper| key(upper) > *range.start())
                })
            };
            assert_eq!(
                scope.intersects(&key(lower), None),
                plain(None),
                "span {lower}.."
            );
            for upper in lower + 1..=100u32 {
                assert_eq!(
                    scope.intersects(&key(lower), Some(&key(upper))),
                    plain(Some(upper)),
                    "span {lower}..{upper}"
                );
            }
        }
    }

    /// Merging a set adds what inserting each of its ranges does, whichever
    /// of the two the ranges are in, and says whether it changed anything.
    #[dialog_common::test]
    fn it_merges_a_set_as_inserting_each_of_its_ranges() {
        let mut state = 7u32;
        let mut below = |n: u32| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) % n
        };
        for _ in 0..200 {
            let mut set = || {
                let mut set = KeyRanges::new();
                for _ in 0..below(12) {
                    let start = below(100);
                    set.insert(key(start)..=key(start + below(8)));
                }
                set
            };
            let (one, other) = (set(), set());
            let mut inserted = one.clone();
            for (start, end) in other.iter() {
                inserted.insert(*start..=*end);
            }
            let mut merged = one.clone();
            let changed = merged.merge(&other);
            assert!(merged.iter().eq(inserted.iter()), "{one:?} and {other:?}");
            assert_eq!(changed, !merged.iter().eq(one.iter()));
            assert!(merged.contains_all(&one) && merged.contains_all(&other));
            assert!(!merged.merge(&other), "all of it is held already");
        }
    }

    /// A set answers as a scope over the same ranges does, whatever order
    /// and overlap they are added in; a range it holds already changes
    /// nothing, and removing the ranges inside a span leaves the ones that
    /// reach past it.
    #[dialog_common::test]
    fn it_keeps_a_set_sorted_and_disjoint_as_ranges_are_added() {
        let raw = vec![
            key(40)..=key(50),
            key(10)..=key(20),
            key(15)..=key(30),
            key(60)..=key(60),
            key(90)..=key(80),
            key(45)..=key(55),
            key(70)..=key(72),
        ];
        let mut set = KeyRanges::new();
        for range in &raw {
            set.insert(range.clone());
        }
        assert!(
            !set.insert(key(41)..=key(54)),
            "a held range changes nothing"
        );
        assert!(set.contains_range(&(key(11)..=key(29))));
        assert!(!set.contains_range(&(key(29)..=key(41))));
        let scope = Scope::new(&raw);
        let held: Vec<_> = set.iter().map(|(start, end)| *start..=*end).collect();
        assert_eq!(
            held,
            vec![
                key(10)..=key(30),
                key(40)..=key(55),
                key(60)..=key(60),
                key(70)..=key(72)
            ]
        );
        let sets = [&set];
        let union = Scope::sets(&sets);
        for at in 0..100u32 {
            assert_eq!(
                union.contains(&key(at)),
                scope.contains(&key(at)),
                "key {at}"
            );
        }
        for lower in 0..100u32 {
            assert_eq!(
                union.intersects(&key(lower), None),
                scope.intersects(&key(lower), None),
                "span {lower}.."
            );
            for upper in lower + 1..=100u32 {
                assert_eq!(
                    union.intersects(&key(lower), Some(&key(upper))),
                    scope.intersects(&key(lower), Some(&key(upper))),
                    "span {lower}..{upper}"
                );
            }
        }
        assert_eq!(set.remove_within(&(key(35)..=key(65))), 2);
        let held: Vec<_> = set.iter().map(|(start, end)| *start..=*end).collect();
        assert_eq!(held, vec![key(10)..=key(30), key(70)..=key(72)]);
        assert_eq!(set.remove_within(&(key(20)..=key(80))), 1);
        assert_eq!(set.len(), 1, "a range reaching past the span stays");
    }

    /// Thousands of ranges, added in no order and removed again, are the ones
    /// a plain list of them holds, and none of the runs they lie in is empty
    /// or longer than [`RUN`]: that is all an insertion shifts.
    #[dialog_common::test]
    fn it_holds_many_ranges_in_short_runs() {
        const KEYS: u32 = 60_000;
        let mut set = KeyRanges::new();
        let mut plain: Vec<(u32, u32)> = Vec::new();
        let mut drawn = 0x9e37_79b9u32;
        let mut draw = |to: u32| {
            drawn ^= drawn << 13;
            drawn ^= drawn >> 17;
            drawn ^= drawn << 5;
            drawn % to
        };
        let mut most = 0;
        for step in 0..12_000 {
            let start = draw(KEYS);
            // Mostly a range that meets none, now and then one over many.
            let end = start + if draw(400) == 0 { draw(3_000) } else { draw(3) };
            let (meet, apart): (Vec<_>, Vec<_>) = match step % 500 {
                499 => {
                    let removed = set.remove_within(&(key(start)..=key(end)));
                    let held = plain.len();
                    plain.retain(|(from, to)| *from < start || *to > end);
                    assert_eq!(removed, held - plain.len(), "step {step}");
                    continue;
                }
                _ => plain
                    .iter()
                    .partition(|(from, to)| *from <= end && *to >= start),
            };
            let held = meet.iter().any(|(from, to)| *from <= start && *to >= end);
            assert_eq!(set.insert(key(start)..=key(end)), !held, "step {step}");
            let from = meet.iter().map(|it| it.0).min().unwrap_or(start);
            let to = meet.iter().map(|it| it.1).max().unwrap_or(end);
            plain = apart;
            plain.push((from.min(start), to.max(end)));
            most = most.max(set.runs().len());
            assert!(set.runs().iter().all(|run| (1..=RUN).contains(&run.len())));
            assert_eq!(set.runs().len() > 1, matches!(set.held, Held::Many(_)));
        }
        assert!(most > 8, "too few ranges to say anything: {most} runs");
        plain.sort_unstable();
        let held: Vec<_> = set.iter().map(|(from, to)| (*from, *to)).collect();
        let plain: Vec<_> = plain.iter().map(|it| (key(it.0), key(it.1))).collect();
        assert_eq!(held, plain);
        assert_eq!(set.len(), plain.len());
        let mut next = plain.iter().peekable();
        for at in 0..KEYS {
            while next.next_if(|(_, to)| *to < key(at)).is_some() {}
            let inside = next.peek().is_some_and(|(from, _)| *from <= key(at));
            assert_eq!(set.contains(&key(at)), inside, "key {at}");
        }
    }

    /// Ranges recorded in order fill the runs they lie in.
    #[dialog_common::test]
    fn it_fills_its_runs_with_ranges_added_in_order() {
        let mut set = KeyRanges::new();
        for at in 0..10 * RUN as u32 {
            set.insert(key(2 * at)..=key(2 * at));
        }
        assert_eq!(set.runs().len(), 10);
    }
}
