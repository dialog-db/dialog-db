//! A merge join over two streams sorted on a shared variable.
//!
//! The nested-loop join this codebase uses today feeds one scan's rows into
//! the other, issuing a fresh index probe per row (see
//! [`AttributeQueryAll::evaluate`](crate::attribute::query::all::AttributeQueryAll)).
//! A merge join instead evaluates both sides *independently* and correlates
//! their outputs by walking two sorted cursors in lockstep, so neither side is
//! re-scanned per row of the other.
//!
//! It applies only when both inputs are already sorted on the join variable
//! (see [`SortOrder`](crate::SortOrder)). This module is the operator alone;
//! nothing plans it yet. It exists to be proven correct against the nested-loop
//! join as an oracle before the planner learns to emit it.
//!
//! # The join key is the caller's, not the operator's
//!
//! Rows arrive already ordered because the scans read an ordered index, and
//! that order is the index's *key encoding*, which is not the same as any
//! `Ord` on the bound value. So the operator does not derive the ordering
//! itself: the caller supplies a `key` function mapping each row to a
//! comparable key in the *same* order both scans produced. The operator then
//! only assumes the two streams agree on that ordering and compares keys with
//! their `Ord`. This keeps the index-encoding concern in the scan layer, where
//! it belongs, and out of the join.

use crate::Term;
use crate::types::Any;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::mem;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use futures_util::StreamExt;
use futures_util::future::try_join_all;
use futures_util::stream::Peekable;

use dialog_common::{ConditionalSend, ConditionalSync};

use crate::attribute::query::PROBE_LOOKAHEAD;
use crate::error::EvaluationError;
use crate::selection::{Match, Selection, one_each};
use crate::try_stream;

/// Joins two selections sorted on a shared variable by merging their sorted
/// runs.
///
/// `key` maps a row to the value it is ordered by; both `left` and `right` must
/// already yield rows in ascending `key` order (the caller establishes this
/// from the scans' [`SortOrder`](crate::SortOrder)). A row for which `key`
/// returns `None` does not participate and is dropped, which is how a row that
/// fails to bind the join variable is handled.
///
/// For each key present on both sides, every left row with that key is combined
/// (via [`Match::combine`]) with every right row with that key. Combinations
/// that disagree on some other shared variable are filtered out. A key on only
/// one side contributes nothing, exactly as an inner join.
///
/// The result carries no ordering guarantee: within an equal-key group the
/// cross product is emitted in an unspecified order, so a join that must feed a
/// further merge would need its output order re-established.
pub fn merge_join<'a, L, R, K, Key>(left: L, right: R, key: K) -> impl Selection + 'a
where
    L: Selection + 'a,
    R: Selection + 'a,
    K: Fn(&Match) -> Option<Key> + ConditionalSend + ConditionalSync + 'a,
    Key: Ord + Clone + ConditionalSend + ConditionalSync + 'a,
{
    try_stream! {
        let mut left = Box::pin(left.peekable());
        let mut right = Box::pin(right.peekable());

        // The current equal-key run buffered from the right side, reused across
        // every left row sharing its key so the right side is read once even in
        // the many-to-many case.
        let mut right_run: Vec<Match> = Vec::new();
        let mut right_run_key: Option<Key> = None;

        while let Some((left_row, left_key)) = next_keyed(&mut left, &key).await? {
            // Advance the right cursor until its buffered run covers left_key,
            // or has moved past it. When the run already holds left_key, reuse
            // it untouched.
            if right_run_key.as_ref() != Some(&left_key) {
                advance_right_to(&mut right, &key, &left_key, &mut right_run, &mut right_run_key)
                    .await?;
            }

            if right_run_key.as_ref() == Some(&left_key) {
                for right_row in &right_run {
                    if let Some(joined) = left_row.clone().combine(right_row) {
                        yield joined;
                    }
                }
            }
        }
    }
}

/// Pull the next row with a key, returning it paired with that key. Rows whose
/// `key` is `None` are skipped.
async fn next_keyed<S, K, Key>(
    stream: &mut Pin<Box<Peekable<S>>>,
    key: &K,
) -> Result<Option<(Match, Key)>, EvaluationError>
where
    S: Selection,
    K: Fn(&Match) -> Option<Key>,
{
    while let Some(item) = stream.next().await {
        let row = item?;
        if let Some(k) = key(&row) {
            return Ok(Some((row, k)));
        }
    }
    Ok(None)
}

/// Advance the right cursor until the buffered run holds the rows whose key is
/// `target`, or the right side has moved to a key past `target` (which leaves
/// the run holding that later group, so a subsequent larger left key can reuse
/// it, or an empty run if the right side is exhausted).
///
/// Both sides are sorted ascending, so once a right key reaches or exceeds
/// `target` no earlier right row can match it; keys strictly below `target` are
/// discarded as they pass.
async fn advance_right_to<S, K, Key>(
    right: &mut Pin<Box<Peekable<S>>>,
    key: &K,
    target: &Key,
    run: &mut Vec<Match>,
    run_key: &mut Option<Key>,
) -> Result<(), EvaluationError>
where
    S: Selection,
    K: Fn(&Match) -> Option<Key>,
    Key: Ord + Clone,
{
    // A buffered run at or past target is already the answer: either it is
    // target's group, or target has no group and this is the next one.
    if let Some(current) = run_key.as_ref()
        && *current >= *target
    {
        return Ok(());
    }

    loop {
        let Some((row, k)) = next_keyed(right, key).await? else {
            run.clear();
            *run_key = None;
            return Ok(());
        };

        match k.cmp(target) {
            Ordering::Less => continue,
            // At target, or overshot it: buffer this key's whole group. The
            // overshoot case leaves a run the next larger left key may reuse.
            Ordering::Equal | Ordering::Greater => {
                run.clear();
                run.push(row);
                *run_key = Some(k.clone());
                buffer_equal_run(right, key, &k, run).await?;
                return Ok(());
            }
        }
    }
}

/// Extend `run` with every subsequent right row whose key equals `key_value`,
/// leaving the first differing row buffered in the peekable stream for the next
/// call.
async fn buffer_equal_run<S, K, Key>(
    right: &mut Pin<Box<Peekable<S>>>,
    key: &K,
    key_value: &Key,
    run: &mut Vec<Match>,
) -> Result<(), EvaluationError>
where
    S: Selection,
    K: Fn(&Match) -> Option<Key>,
    Key: Ord,
{
    loop {
        match right.as_mut().peek().await {
            Some(Ok(row)) => match key(row) {
                Some(next_key) if next_key == *key_value => {
                    let row = right.next().await.expect("peek observed a row")?;
                    run.push(row);
                }
                _ => return Ok(()),
            },
            // A pending error is surfaced when `next_keyed` next polls the
            // stream; leave it in place.
            Some(Err(_)) => return Ok(()),
            None => return Ok(()),
        }
    }
}

/// One input to [`multi_merge_join`]: a sorted selection advanced as an
/// equal-key group buffer.
struct Cursor<S: Selection, Key> {
    stream: Pin<Box<Peekable<S>>>,
    /// The buffered group for the cursor's current key.
    run: Vec<Match>,
    /// The current key, or `None` once the stream is exhausted.
    key: Option<Key>,
}

impl<S, Key> Cursor<S, Key>
where
    S: Selection,
    Key: Ord + Clone,
{
    async fn new<K>(stream: S, key_of: &K) -> Result<Self, EvaluationError>
    where
        K: Fn(&Match) -> Option<Key>,
    {
        let mut cursor = Self {
            stream: Box::pin(stream.peekable()),
            run: Vec::new(),
            key: None,
        };
        cursor.load_next_group(key_of).await?;
        Ok(cursor)
    }

    /// Replace the buffered group with the next key's group (the smallest key
    /// strictly greater than the current one), leaving the cursor exhausted if
    /// the stream ends.
    async fn load_next_group<K>(&mut self, key_of: &K) -> Result<(), EvaluationError>
    where
        K: Fn(&Match) -> Option<Key>,
    {
        self.run.clear();
        let Some((row, key)) = next_keyed(&mut self.stream, key_of).await? else {
            self.key = None;
            return Ok(());
        };
        self.run.push(row);
        buffer_equal_run(&mut self.stream, key_of, &key, &mut self.run).await?;
        self.key = Some(key);
        Ok(())
    }

    /// Advance until the cursor's key is at least `target`, skipping groups
    /// below it. Returns after loading the first group whose key `>= target`,
    /// or on exhaustion.
    async fn advance_to<K>(&mut self, key_of: &K, target: &Key) -> Result<(), EvaluationError>
    where
        K: Fn(&Match) -> Option<Key>,
    {
        while let Some(current) = self.key.as_ref() {
            if current >= target {
                return Ok(());
            }
            self.load_next_group(key_of).await?;
        }
        Ok(())
    }
}

/// Intersects N selections all sorted on the same shared variable, joining
/// every N-way group whose key is present on *every* input.
///
/// This is the single-variable case of a worst-case-optimal join: all N
/// cursors advance in lockstep on one key, so an entity absent from any one
/// input is skipped in a single pass across all inputs, and no intermediate
/// join is ever materialized. A concept's implicit rule (one `(this, attr, v)`
/// premise per field, all sharing `this`) is exactly this shape.
///
/// Every input must yield rows in ascending `key` order under the same
/// encoding (the caller establishes this from each scan's
/// [`SortOrder`](crate::SortOrder)). An empty input list yields nothing. A
/// single input passes its rows through, keyed. Rows within an equal-key group
/// are combined as a cross product across all inputs, and any combination that
/// disagrees on a non-key variable is dropped, exactly as the binary
/// [`merge_join`].
///
/// This is an *inner* intersection: an input that lacks the key contributes
/// nothing, so an entity missing any required attribute is excluded. Optional
/// (left-join) attributes are therefore NOT handled here; a concept with
/// optional fields cannot use this directly without widening the missing side.
pub fn multi_merge_join<'a, S, K, Key>(inputs: Vec<S>, key: K) -> impl Selection + 'a
where
    S: Selection + 'a,
    K: Fn(&Match) -> Option<Key> + ConditionalSend + ConditionalSync + 'a,
    Key: Ord + Clone + ConditionalSend + ConditionalSync + 'a,
{
    multi_merge_join_repeating(inputs, key, false)
}

/// [`multi_merge_join`], where `repeats` says that several inputs can
/// answer one binding with several rows: the partial rows of a group are kept
/// to one for each binding after every input ([`one_each`]), or they would
/// multiply with each.
pub(crate) fn multi_merge_join_repeating<'a, S, K, Key>(
    inputs: Vec<S>,
    key: K,
    repeats: bool,
) -> impl Selection + 'a
where
    S: Selection + 'a,
    K: Fn(&Match) -> Option<Key> + ConditionalSend + ConditionalSync + 'a,
    Key: Ord + Clone + ConditionalSend + ConditionalSync + 'a,
{
    try_stream! {
        if inputs.is_empty() {
            return;
        }

        // Every cursor's first group is independent work, and over a cold
        // replica each one's first read is a round trip: open them together
        // rather than paying the round trips one input after another.
        let mut cursors: Vec<Cursor<S, Key>> =
            try_join_all(inputs.into_iter().map(|input| Cursor::new(input, &key))).await?;

        // Lockstep intersection: repeatedly bring every cursor up to the
        // current maximum key. When they all agree, that key is in every
        // input; emit its N-way cross product and step all cursors past it.
        loop {
            // The largest current key across all cursors, or stop if any
            // cursor is exhausted (no further key can be in every input).
            let mut max: Option<Key> = None;
            let mut exhausted = false;
            for cursor in &cursors {
                match cursor.key.as_ref() {
                    None => {
                        exhausted = true;
                        break;
                    }
                    Some(k) => {
                        if max.as_ref().is_none_or(|m| k > m) {
                            max = Some(k.clone());
                        }
                    }
                }
            }
            if exhausted {
                break;
            }
            let max = max.expect("non-empty, non-exhausted cursors have a max");

            // Pull every cursor up to max, together: each advance walks its
            // own range, so the reads they need overlap instead of queuing.
            try_join_all(
                cursors
                    .iter_mut()
                    .map(|cursor| cursor.advance_to(&key, &max)),
            )
            .await?;

            // All at max means the key is in every input. If any overshot,
            // restart the round with the new maximum.
            if cursors.iter().all(|c| c.key.as_ref() == Some(&max)) {
                for combined in cross_combine(&cursors, repeats) {
                    yield combined;
                }
                // Step every cursor to its next group so the next round makes
                // progress, again together.
                try_join_all(
                    cursors
                        .iter_mut()
                        .map(|cursor| cursor.load_next_group(&key)),
                )
                .await?;
            }
        }
    }
}

/// What a left merge binds Absent where an optional side holds no row.
pub(crate) struct Missing {
    /// The side's value.
    pub value: Term<Any>,
    /// The cause of the side's fact.
    pub cause: Term<Any>,
    /// The layer the side is read in.
    pub layer: Term<Any>,
    /// Whether the side's fact was deduced.
    pub deduced: Term<Any>,
}

impl Missing {
    /// Extends each of `rows`, which share a key, into every row of `run`
    /// it reads: the side's rows of that key.
    fn extend(&self, rows: &mut Vec<Match>, run: &[Match]) -> Result<(), EvaluationError> {
        // At most one row comes of each unless the side holds several, so
        // the rows are extended where they stand: no list is made, and no
        // row moved, for a row and side.
        match run {
            [] => return self.widen_each(rows),
            [only] if self.layer.name().is_none() => {
                rows.retain_mut(|row| match mem::take(row).combine(only) {
                    Some(combined) => {
                        *row = combined;
                        true
                    }
                    None => false,
                });
                return Ok(());
            }
            _ => {}
        }
        let mut next = Vec::with_capacity(rows.len() * run.len());
        for mut row in rows.drain(..) {
            let mut held = run.iter().filter(|only| self.holds(&row, only)).peekable();
            if held.peek().is_some() {
                next.extend(held.filter_map(|only| row.clone().combine(only)));
            } else if self.widen(&mut row)? {
                next.push(row);
            }
        }
        *rows = next;
        Ok(())
    }

    /// Whether `row` reads `extension`, a row of the side: any, unless it
    /// binds the side's layer, and then one of that layer. A row that holds
    /// the layer Absent says there is no such fact, which one of any layer
    /// contradicts: the two do not combine.
    fn holds(&self, row: &Match, extension: &Match) -> bool {
        match self
            .layer
            .name()
            .and_then(|layer| Some((layer, row.value_of(layer)?)))
        {
            Some((layer, bound)) => Some(bound) == extension.value_of(layer),
            None => true,
        }
    }

    /// [`Self::widen`] of each of `rows`, leaving out those it drops.
    fn widen_each(&self, rows: &mut Vec<Match>) -> Result<(), EvaluationError> {
        let mut widened = Ok(());
        rows.retain_mut(|row| {
            self.widen(row).unwrap_or_else(|error| {
                widened = Err(error);
                false
            })
        });
        widened
    }

    /// Binds what the side gives Absent in `row`, for which it holds no
    /// row. `false` where the row is dropped: it binds the side's value, its
    /// cause or whether it was deduced Present.
    fn widen(&self, row: &mut Match) -> Result<bool, EvaluationError> {
        let compared = [&self.value, &self.cause, &self.deduced];
        if compared
            .iter()
            .any(|term| presence(row, term) == Some(true))
        {
            return Ok(false);
        }
        for term in compared {
            row.bind_absent(term)?;
        }
        if presence(row, &self.layer).is_none() {
            row.bind_absent(&self.layer)?;
        }
        Ok(true)
    }
}

/// Whether `row` binds the variable `term` names Present, or `None` where
/// it does not bind it, or `term` names none.
fn presence(row: &Match, term: &Term<Any>) -> Option<bool> {
    row.presence(term.name()?)
}

/// An ordered input of [`held_merge_join`], and the groups read of it so far.
struct Held<S: Selection, Key> {
    stream: Pin<Box<Peekable<S>>>,
    /// Every group read, in ascending order of its key. All but the last is
    /// whole.
    groups: Vec<(Key, Vec<Match>)>,
    ended: bool,
}

impl<S, Key> Held<S, Key>
where
    S: Selection,
    Key: Ord + Clone,
{
    fn new(stream: S) -> Self {
        Self {
            stream: Box::pin(stream.peekable()),
            groups: Vec::new(),
            ended: false,
        }
    }

    /// Reads one row more, and holds it.
    async fn read_on<K>(&mut self, key_of: &K) -> Result<(), EvaluationError>
    where
        K: Fn(&Match) -> Option<Key>,
    {
        let Some((row, key)) = next_keyed(&mut self.stream, key_of).await? else {
            self.ended = true;
            return Ok(());
        };
        match self.groups.last_mut() {
            Some((last, rows)) if *last == key => rows.push(row),
            _ => self.groups.push((key, vec![row])),
        }
        Ok(())
    }

    /// Reads until the group of `target`, if there is one, is whole: up to
    /// the first row past it.
    async fn read_past<K>(&mut self, key_of: &K, target: &Key) -> Result<(), EvaluationError>
    where
        K: Fn(&Match) -> Option<Key>,
    {
        while !self.ended && self.groups.last().is_none_or(|(last, _)| last <= target) {
            self.read_on(key_of).await?;
        }
        Ok(())
    }

    fn group(&self, key: &Key) -> &[Match] {
        match self.groups.binary_search_by(|(at, _)| at.cmp(key)) {
            Ok(at) => &self.groups[at].1,
            Err(_) => &[],
        }
    }
}

/// A row and its key, or why there is none.
type Keyed<Key> = Result<(Match, Key), EvaluationError>;

/// The unordered input of [`held_merge_join`], and the rows taken of it that
/// are not joined yet.
struct Leading<S: Selection, Key> {
    stream: Pin<Box<S>>,
    ahead: VecDeque<Keyed<Key>>,
    ended: bool,
    /// How many rows were asked of it.
    asked: usize,
}

impl<S: Selection, Key> Leading<S, Key> {
    fn new(stream: S) -> Self {
        Self {
            stream: Box::pin(stream),
            ahead: VecDeque::new(),
            ended: false,
            asked: 0,
        }
    }

    /// Takes the rows at hand until `most` are held. True once one is, or
    /// none is left.
    fn poll_ahead<K>(&mut self, context: &mut Context<'_>, key_of: &K, most: usize) -> bool
    where
        K: Fn(&Match) -> Option<Key>,
    {
        while !self.ended && self.ahead.len() < most {
            match self.stream.as_mut().poll_next(context) {
                Poll::Ready(Some(Ok(row))) => {
                    if let Some(key) = key_of(&row) {
                        self.ahead.push_back(Ok((row, key)));
                    }
                }
                Poll::Ready(Some(Err(error))) => {
                    self.ahead.push_back(Err(error));
                    self.ended = true;
                }
                Poll::Ready(None) => self.ended = true,
                Poll::Pending => break,
            }
        }
        self.ended || !self.ahead.is_empty()
    }

    /// Its next row, once `beside` is done too, or what went wrong with
    /// `beside`.
    ///
    /// The input reads for the rows after the next one, and only while it is
    /// polled. So while `beside` waits it is polled on, and the rows that
    /// come of it are held: left at its next row, a read it had begun, whose
    /// answer says what to fetch, would wait for `beside`, a round trip. As
    /// many are held as were asked for, so that a reader of a few rows has
    /// little read for it, and [`PROBE_LOOKAHEAD`] at most.
    async fn next_beside<K, T>(
        &mut self,
        key_of: &K,
        beside: impl Future<Output = Result<T, EvaluationError>>,
    ) -> Result<Option<Keyed<Key>>, EvaluationError>
    where
        K: Fn(&Match) -> Option<Key>,
    {
        self.asked += 1;
        use std::sync::atomic::Ordering::SeqCst;
        use crate::concept::query::{ZB_LEAD, ZB_STILL};
        let still = ZB_STILL.load(SeqCst);
        if self.asked == 1 { ZB_LEAD[0].fetch_add(1, SeqCst); }
        let most = if still { 1 } else { self.asked.min(PROBE_LOOKAHEAD) };
        let mut beside = pin!(beside);
        let mut waits = true;
        poll_fn(|context| {
            if waits && let Poll::Ready(done) = beside.as_mut().poll(context) {
                done?;
                waits = false;
            }
            let most = if waits { most } else { 1 };
            match self.poll_ahead(context, key_of, most) && !waits {
                true => Poll::Ready(Ok::<_, EvaluationError>(())),
                false => Poll::Pending,
            }
        })
        .await?;
        ZB_LEAD[1].fetch_max(self.ahead.len(), SeqCst);
        if self.ahead.len() > 1 { ZB_LEAD[2].fetch_add(1, SeqCst); }
        Ok(self.ahead.pop_front())
    }
}

/// `rows` of the key `at`, extended by each of `sides` in turn.
fn extended_by_each<S, Key>(
    mut rows: Vec<Match>,
    sides: &[Held<S, Key>],
    absent: &[Missing],
    at: &Key,
) -> Result<Vec<Match>, EvaluationError>
where
    S: Selection,
    Key: Ord + Clone,
{
    for (side, absent) in sides.iter().zip(absent) {
        if rows.is_empty() {
            break;
        }
        absent.extend(&mut rows, side.group(at))?;
    }
    Ok(rows)
}

/// [`multi_merge_join`] where the input at `unordered` answers in no order,
/// and every other in ascending `key` order.
///
/// Each row of the unordered input is joined as it comes. The others are
/// read as far as its key and no farther, and what was read of them is held
/// for the rows after it, whose keys may lie before. The `optional` sides,
/// each with what it binds absent, are ordered too and held alike, and
/// joined as [`left_merge_join`] joins them. So a caller that stops
/// after a few rows has read little of any input, where sorting the unordered
/// one reads all of it first; one that takes every row has held the ordered
/// inputs, up to the largest key the unordered one has, in memory.
///
/// Rows come out in the order of the unordered input.
pub(crate) fn held_merge_join<'a, S, K, Key>(
    mut inputs: Vec<S>,
    unordered: usize,
    optional: Vec<(S, Missing)>,
    key: K,
) -> impl Selection + 'a
where
    S: Selection + 'a,
    K: Fn(&Match) -> Option<Key> + ConditionalSend + ConditionalSync + 'a,
    Key: Ord + Clone + ConditionalSend + ConditionalSync + 'a,
{
    try_stream! {
        let mut leading = Leading::new(inputs.remove(unordered));
        let required = inputs.len();
        let (sides, absent): (Vec<S>, Vec<Missing>) = optional.into_iter().unzip();
        let mut held: Vec<Held<S, Key>> =
            inputs.into_iter().chain(sides).map(Held::new).collect();

        // The first read of each is independent work, and over a cold
        // replica a round trip: they are made together, as is what each step
        // below needs of the ordered inputs and the row after it.
        let opened = try_join_all(held.iter_mut().map(|input| input.read_on(&key)));
        let mut current = leading.next_beside(&key, opened).await?;
        // What is wrong with a row is told after the rows before it.
        while let Some((row, at)) = current.transpose()? {
            // An input that holds nothing has nothing to join with.
            if held[..required].iter().any(|input| input.ended && input.groups.is_empty()) {
                break;
            }
            let read = try_join_all(held.iter_mut().map(|input| input.read_past(&key, &at)));
            let next = leading.next_beside(&key, read).await?;

            // The inputs are combined in the order they were given in.
            let mut rows = Vec::new();
            let row = [row];
            let groups = held[..unordered]
                .iter()
                .map(|input| input.group(&at))
                .chain([row.as_slice()])
                .chain(held[unordered..required].iter().map(|input| input.group(&at)));
            for (index, group) in groups.enumerate() {
                rows = match index {
                    0 => group.to_vec(),
                    _ => rows
                        .iter()
                        .flat_map(|partial: &Match| {
                            group.iter().filter_map(|row| partial.clone().combine(row))
                        })
                        .collect(),
                };
                if rows.is_empty() {
                    break;
                }
            }
            let rows = extended_by_each(rows, &held[required..], &absent, &at)?;
            for row in rows {
                yield row;
            }
            current = next;
        }
    }
}

/// A left merge's optional side: its cursor, and what it binds Absent.
type Side<S, Key> = (Cursor<S, Key>, Missing);

/// Left-joins `left`, sorted on a key, with each of `optional`, sorted on
/// the same key. The streaming form of an optional field's per-row probe
/// (`OptionalAttributeQuery::evaluate`): each side is read once, in order,
/// instead of once per left row, and a row comes out as the probe would
/// yield it.
///
/// A left row extends into every row of a side that holds its key; a
/// combination that disagrees on a shared variable is dropped, as the
/// probe, resolving the row's bindings, would have read nothing that
/// matched it. Where the left row binds the side's layer, the side's rows
/// are those of that layer: the probe would have read no other.
///
/// Where a side holds no such row, what happens depends on the side's
/// value, its cause and whether it was deduced, its `absent` terms, in the
/// row:
///
/// - one of them already Present (pinned, as by an earlier field sharing the
///   variable): the row is dropped, as a pinned value no fact matches is
///   a mismatch and not absence;
/// - otherwise: every term is bound
///   [`Binding::Absent`](crate::Binding::Absent), as the probe's fallback
///   binds them, and the row passes. One an earlier field claimed Absent
///   stays so, and a layer the row binds stays as it is.
///
/// Where a side holds such a row, a left row that holds one of the terms, or
/// the layer, Absent is dropped: what the side holds contradicts it.
///
/// `repeats` is as [`multi_merge_join_repeating`] takes it.
///
/// Rows come out in `left`'s order.
pub(crate) fn left_merge_join<'a, L, S, K, Key>(
    left: L,
    optional: Vec<(S, Missing)>,
    key: K,
    repeats: bool,
) -> impl Selection + 'a
where
    L: Selection + 'a,
    S: Selection + 'a,
    K: Fn(&Match) -> Option<Key> + ConditionalSend + ConditionalSync + 'a,
    Key: Ord + Clone + ConditionalSend + ConditionalSync + 'a,
{
    try_stream! {
        let mut sides: Vec<Side<S, Key>> = Vec::new();
        let opened = try_join_all(optional.into_iter().map(|(side, absent)| {
            let key = &key;
            async move { Ok::<_, EvaluationError>((Cursor::new(side, key).await?, absent)) }
        }))
        .await?;
        sides.extend(opened);
        for await row in left {
            let row = row?;
            let Some(at) = key(&row) else {
                continue;
            };
            let mut rows = vec![row];
            for (cursor, absent) in sides.iter_mut() {
                cursor.advance_to(&key, &at).await?;
                let run: &[Match] = match cursor.key.as_ref() == Some(&at) {
                    true => &cursor.run,
                    false => &[],
                };
                absent.extend(&mut rows, run)?;
                if repeats && run.len() > 1 {
                    rows = one_each(rows);
                }
                if rows.is_empty() {
                    break;
                }
            }
            for row in rows {
                yield row;
            }
        }
    }
}

/// The cross product of every cursor's buffered group, folded left to right via
/// [`Match::combine`]; combinations that disagree on a non-key variable are
/// dropped. `repeats` is as [`multi_merge_join_repeating`] takes it.
fn cross_combine<S, Key>(cursors: &[Cursor<S, Key>], repeats: bool) -> Vec<Match>
where
    S: Selection,
    Key: Ord + Clone,
{
    let mut cursors = cursors.iter();
    let Some(first) = cursors.next() else {
        return Vec::new();
    };
    let mut acc: Vec<Match> = first.run.clone();
    for cursor in cursors {
        // A group of one row (every cardinality-one field) extends each
        // partial row in place: cloning the partial for every input copied
        // the row's growing bindings once per field.
        if let [row] = cursor.run.as_slice() {
            acc = acc
                .into_iter()
                .filter_map(|partial| partial.combine(row))
                .collect();
            if acc.is_empty() {
                break;
            }
            continue;
        }
        let mut next = Vec::new();
        for partial in &acc {
            for row in &cursor.run {
                if let Some(combined) = partial.clone().combine(row) {
                    next.push(combined);
                }
            }
        }
        acc = match repeats {
            true => one_each(next),
            false => next,
        };
        if acc.is_empty() {
            break;
        }
    }
    acc
}

#[cfg(test)]
mod tests {
    use super::{Missing, held_merge_join, left_merge_join, merge_join, multi_merge_join};
    use crate::error::EvaluationError;
    use crate::selection::{Match, Selection};
    use crate::types::Any;
    use crate::{Term, Value};
    use futures::channel::oneshot;
    use futures_util::{StreamExt, TryStreamExt, poll, stream};
    use std::iter;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// A row binding `join` to `key` and `tag` to a per-row marker, so the
    /// oracle can tell which side each binding came from.
    fn row(join: i64, tag_var: &str, tag: i64) -> Match {
        let mut m = Match::new();
        m.bind(&Term::var("j"), Value::from(join)).unwrap();
        m.bind(&Term::var(tag_var), Value::from(tag)).unwrap();
        m
    }

    /// The join key: the `Present` value of `j`, compared as i64 so the test's
    /// ordering is unambiguous (the real caller supplies encoded-order bytes).
    fn key(m: &Match) -> Option<i64> {
        m.value_of("j").and_then(|v| match v {
            Value::SignedInt(n) => Some(*n as i64),
            _ => None,
        })
    }

    fn seed(rows: Vec<Match>) -> impl Selection {
        stream::iter(rows.into_iter().map(Ok))
    }

    /// Reference inner join: the O(n*m) nested-loop combine, the oracle the
    /// merge must match. Independent of sort order.
    fn nested_loop(left: &[Match], right: &[Match]) -> Vec<Match> {
        let mut out = Vec::new();
        for l in left {
            for r in right {
                // Only correlate rows that agree on the join key, mirroring
                // what an equi-join on `j` does.
                if key(l).is_some()
                    && key(l) == key(r)
                    && let Some(joined) = l.clone().combine(r)
                {
                    out.push(joined);
                }
            }
        }
        out
    }

    /// Compare two result sets ignoring order: sort each by (j, l, r) markers.
    fn normalize(mut rows: Vec<Match>) -> Vec<(i64, Option<i64>, Option<i64>)> {
        let mut keyed: Vec<_> = rows
            .drain(..)
            .map(|m| {
                let j = key(&m).unwrap_or(i64::MIN);
                let l = m.value_of("l").and_then(as_int);
                let r = m.value_of("r").and_then(as_int);
                (j, l, r)
            })
            .collect();
        keyed.sort();
        keyed
    }

    fn as_int(v: &Value) -> Option<i64> {
        match v {
            Value::SignedInt(n) => Some(*n as i64),
            _ => None,
        }
    }

    async fn run_merge(left: Vec<Match>, right: Vec<Match>) -> Vec<Match> {
        merge_join(seed(left), seed(right), key)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
    }

    /// A row binding `j` (the join key) and one tag var; used for N-way tests
    /// where each input tags with a distinct variable so the oracle can see
    /// every side contributed.
    fn nrow(join: i64, tag_var: &str, tag: i64) -> Match {
        row(join, tag_var, tag)
    }

    /// Reference N-way inner intersection: the O(product) nested combine over
    /// all inputs, keeping only entities present in every input.
    fn nested_intersect(inputs: &[Vec<Match>]) -> Vec<Match> {
        let mut acc: Vec<Match> = vec![Match::new()];
        for input in inputs {
            let mut next = Vec::new();
            for partial in &acc {
                for row in input {
                    if key(row).is_some()
                        && let Some(combined) = partial.clone().combine(row)
                    {
                        next.push(combined);
                    }
                }
            }
            acc = next;
        }
        // Keep only combinations that bound the join key from some input (an
        // all-empty-input product would otherwise leak the empty seed).
        acc.into_iter().filter(|m| key(m).is_some()).collect()
    }

    fn normalize_keys(mut rows: Vec<Match>) -> Vec<i64> {
        let mut keys: Vec<i64> = rows.drain(..).filter_map(|m| key(&m)).collect();
        keys.sort();
        keys
    }

    async fn run_multi(inputs: Vec<Vec<Match>>) -> Vec<Match> {
        let streams: Vec<_> = inputs.into_iter().map(seed).collect();
        multi_merge_join(streams, key)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
    }

    #[dialog_common::test]
    async fn it_intersects_three_inputs_on_the_shared_key() {
        // Only keys present in ALL THREE survive: 2 and 5.
        let a = vec![
            nrow(1, "a", 1),
            nrow(2, "a", 2),
            nrow(5, "a", 5),
            nrow(7, "a", 7),
        ];
        let b = vec![nrow(2, "b", 2), nrow(3, "b", 3), nrow(5, "b", 5)];
        let c = vec![
            nrow(0, "c", 0),
            nrow(2, "c", 2),
            nrow(5, "c", 5),
            nrow(9, "c", 9),
        ];

        let got = run_multi(vec![a.clone(), b.clone(), c.clone()]).await;
        assert_eq!(normalize_keys(got.clone()), vec![2, 5]);
        // And it agrees with the nested oracle exactly.
        let oracle = nested_intersect(&[a, b, c]);
        assert_eq!(normalize_keys(got), normalize_keys(oracle));
    }

    #[dialog_common::test]
    async fn it_matches_the_nested_intersect_over_five_inputs() {
        // Five inputs (the Bug concept's arity), small key domain so the
        // intersection is non-trivial and many-to-one collisions occur.
        let mk = |tag: &str, keys: &[i64]| -> Vec<Match> {
            keys.iter()
                .enumerate()
                .map(|(i, k)| nrow(*k, tag, i as i64))
                .collect()
        };
        let inputs = vec![
            mk("a", &[1, 2, 3, 4, 5, 6]),
            mk("b", &[2, 3, 4, 5, 6]),
            mk("c", &[3, 4, 5, 6, 7]),
            mk("d", &[3, 4, 5]),
            mk("e", &[4, 5, 8]),
        ];
        // Present in all five: 4 and 5.
        let got = run_multi(inputs.clone()).await;
        assert_eq!(normalize_keys(got.clone()), vec![4, 5]);
        assert_eq!(
            normalize_keys(got),
            normalize_keys(nested_intersect(&inputs))
        );
    }

    #[dialog_common::test]
    async fn it_yields_nothing_when_one_input_is_empty() {
        let a = vec![nrow(1, "a", 1), nrow(2, "a", 2)];
        let empty: Vec<Match> = vec![];
        let c = vec![nrow(1, "c", 1), nrow(2, "c", 2)];
        assert!(run_multi(vec![a, empty, c]).await.is_empty());
    }

    #[dialog_common::test]
    async fn it_passes_a_single_input_through() {
        let a = vec![nrow(1, "a", 1), nrow(3, "a", 3)];
        let got = run_multi(vec![a]).await;
        assert_eq!(normalize_keys(got), vec![1, 3]);
    }

    #[dialog_common::test]
    async fn it_combines_many_to_many_across_inputs() {
        // Key 5 has two rows in input a and two in input b: the intersection
        // must produce the 2x2 cross product for that key.
        let a = vec![nrow(5, "a", 1), nrow(5, "a", 2)];
        let b = vec![nrow(5, "b", 1), nrow(5, "b", 2)];
        let got = run_multi(vec![a.clone(), b.clone()]).await;
        assert_eq!(got.len(), 4);
        assert_eq!(normalize_keys(got), vec![5, 5, 5, 5]);
    }

    #[dialog_common::test]
    async fn it_matches_the_nested_intersect_over_random_shapes() {
        let mut state: u64 = 0xD1B54A32D192ED03;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as i64
        };
        for _ in 0..150 {
            let arity = 2 + (next().unsigned_abs() % 4) as usize; // 2..5 inputs
            let inputs: Vec<Vec<Match>> = (0..arity)
                .map(|t| {
                    let len = (next().unsigned_abs() % 7) as usize;
                    let mut keys: Vec<i64> =
                        (0..len).map(|_| next().unsigned_abs() as i64 % 6).collect();
                    keys.sort();
                    keys.iter()
                        .enumerate()
                        .map(|(i, k)| nrow(*k, &format!("t{t}"), i as i64))
                        .collect()
                })
                .collect();
            let got = run_multi(inputs.clone()).await;
            assert_eq!(
                normalize_keys(got),
                normalize_keys(nested_intersect(&inputs)),
                "diverged on inputs {inputs:?}"
            );
        }
    }

    #[dialog_common::test]
    async fn it_matches_the_nested_loop_on_a_one_to_one_join() {
        let left = vec![row(1, "l", 10), row(2, "l", 20), row(3, "l", 30)];
        let right = vec![row(2, "r", 200), row(3, "r", 300), row(4, "r", 400)];

        let merged = run_merge(left.clone(), right.clone()).await;
        assert_eq!(normalize(merged), normalize(nested_loop(&left, &right)));
    }

    #[dialog_common::test]
    async fn it_matches_the_nested_loop_on_a_many_to_many_join() {
        // Two left rows and three right rows all share key 5: the equal-key
        // group must produce the full 2x3 cross product.
        let left = vec![row(5, "l", 1), row(5, "l", 2), row(7, "l", 3)];
        let right = vec![
            row(5, "r", 100),
            row(5, "r", 200),
            row(5, "r", 300),
            row(7, "r", 400),
        ];

        let merged = run_merge(left.clone(), right.clone()).await;
        let oracle = nested_loop(&left, &right);
        assert_eq!(merged.len(), oracle.len());
        assert_eq!(normalize(merged), normalize(oracle));
    }

    #[dialog_common::test]
    async fn it_matches_the_nested_loop_with_disjoint_and_gapped_keys() {
        // Interleaved keys with gaps on both sides, so the cursor has to skip
        // right keys below a left key and left keys with no right match.
        let left = vec![
            row(1, "l", 1),
            row(4, "l", 4),
            row(6, "l", 6),
            row(9, "l", 9),
        ];
        let right = vec![
            row(2, "r", 2),
            row(4, "r", 4),
            row(5, "r", 5),
            row(9, "r", 9),
        ];

        let merged = run_merge(left.clone(), right.clone()).await;
        assert_eq!(normalize(merged), normalize(nested_loop(&left, &right)));
    }

    #[dialog_common::test]
    async fn it_yields_nothing_when_no_keys_overlap() {
        let left = vec![row(1, "l", 1), row(3, "l", 3)];
        let right = vec![row(2, "r", 2), row(4, "r", 4)];

        let merged = run_merge(left, right).await;
        assert!(merged.is_empty());
    }

    #[dialog_common::test]
    async fn it_handles_an_empty_side() {
        let left = vec![row(1, "l", 1), row(2, "l", 2)];
        let merged = run_merge(left.clone(), vec![]).await;
        assert!(merged.is_empty());

        let right = vec![row(1, "r", 1)];
        let merged = run_merge(vec![], right).await;
        assert!(merged.is_empty());
    }

    /// A deterministic pseudo-random sweep: many left/right key multisets built
    /// from a linear-congruential generator, each joined both ways and checked
    /// against the oracle. This exercises the cursor's reuse path (consecutive
    /// left keys falling in right-side gaps, then hitting a buffered group) far
    /// more thoroughly than the hand-picked cases.
    #[dialog_common::test]
    async fn it_matches_the_nested_loop_over_many_random_shapes() {
        // No Math.random in this environment; a fixed LCG keeps it reproducible.
        let mut state: u64 = 0x9E3779B97F4A7C15;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as i64
        };

        for _ in 0..200 {
            let left_len = (next().unsigned_abs() % 8) as usize;
            let right_len = (next().unsigned_abs() % 8) as usize;
            // Keys drawn from a small domain so collisions (many-to-many) are
            // common; sorted ascending to satisfy the merge precondition.
            let mut left_keys: Vec<i64> = (0..left_len)
                .map(|_| next().unsigned_abs() as i64 % 5)
                .collect();
            let mut right_keys: Vec<i64> = (0..right_len)
                .map(|_| next().unsigned_abs() as i64 % 5)
                .collect();
            left_keys.sort();
            right_keys.sort();

            let left: Vec<Match> = left_keys
                .iter()
                .enumerate()
                .map(|(i, k)| row(*k, "l", i as i64))
                .collect();
            let right: Vec<Match> = right_keys
                .iter()
                .enumerate()
                .map(|(i, k)| row(*k, "r", i as i64))
                .collect();

            let merged = run_merge(left.clone(), right.clone()).await;
            assert_eq!(
                normalize(merged),
                normalize(nested_loop(&left, &right)),
                "diverged on left={left_keys:?} right={right_keys:?}"
            );
        }
    }

    #[dialog_common::test]
    async fn it_filters_rows_that_disagree_on_a_non_join_variable() {
        // Both sides bind a shared variable `x`; only rows agreeing on it
        // survive the combine, even when the join key matches.
        let mut l1 = Match::new();
        l1.bind(&Term::var("j"), Value::from(1i64)).unwrap();
        l1.bind(&Term::var("x"), Value::from(100i64)).unwrap();
        let mut l2 = Match::new();
        l2.bind(&Term::var("j"), Value::from(1i64)).unwrap();
        l2.bind(&Term::var("x"), Value::from(999i64)).unwrap();

        let mut r = Match::new();
        r.bind(&Term::var("j"), Value::from(1i64)).unwrap();
        r.bind(&Term::var("x"), Value::from(100i64)).unwrap();

        let merged = merge_join(seed(vec![l1, l2]), seed(vec![r]), key)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        // Only l1 (x=100) unifies with r (x=100); l2 (x=999) is filtered.
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].value_of("x").and_then(as_int), Some(100));
    }
    /// Opening the cursors must read every input's first group together:
    /// each input yields its first row only after parking once, and a
    /// gauge counts how many inputs are parked at the same time. Opened
    /// one after another the gauge never passes one, which over a cold
    /// replica is one round trip per input before the merge can start.
    #[dialog_common::test]
    async fn it_opens_every_cursor_concurrently() {
        use std::future::poll_fn;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::Poll;

        let parked = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let gauged = |rows: Vec<Match>| {
            let parked = parked.clone();
            let peak = peak.clone();
            crate::try_stream! {
                for row in rows {
                    let now = parked.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    let mut yielded = false;
                    poll_fn(|context| {
                        if yielded {
                            Poll::Ready(())
                        } else {
                            yielded = true;
                            context.waker().wake_by_ref();
                            Poll::Pending
                        }
                    })
                    .await;
                    parked.fetch_sub(1, Ordering::SeqCst);
                    yield row;
                }
            }
        };
        let inputs = vec![
            gauged(vec![nrow(1, "a", 1), nrow(2, "a", 2)]),
            gauged(vec![nrow(1, "b", 1), nrow(2, "b", 2)]),
            gauged(vec![nrow(1, "c", 1), nrow(2, "c", 2)]),
        ];
        let got = multi_merge_join(inputs, key)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(normalize_keys(got), vec![1, 2]);
        assert!(
            peak.load(Ordering::SeqCst) > 1,
            "the cursors must open together: at most {} input was ever \
             parked on its first read at once",
            peak.load(Ordering::SeqCst)
        );
    }

    /// What an optional field's per-row probe yields for `row`: every
    /// side row holding its key extends it, and a row with none binds the
    /// side's term Absent. The oracle the left merge must match.
    fn probe_each(row: &Match, sides: &[(Vec<Match>, &str)]) -> Vec<Match> {
        let mut rows = vec![row.clone()];
        for (side, name) in sides {
            let holding: Vec<&Match> = side.iter().filter(|other| key(other) == key(row)).collect();
            rows = if holding.is_empty() {
                rows.into_iter()
                    .map(|mut row| {
                        row.bind_absent(&Term::var(*name)).unwrap();
                        row
                    })
                    .collect()
            } else {
                rows.iter()
                    .flat_map(|row| {
                        holding
                            .iter()
                            .filter_map(|other| row.clone().combine(other))
                    })
                    .collect()
            };
        }
        rows
    }

    /// Each row's markers, Absent as `-1`, unbound as `None`, in order.
    fn markers(rows: &[Match], names: &[&str]) -> Vec<Vec<Option<i64>>> {
        rows.iter()
            .map(|row| {
                iter::once(key(row))
                    .chain(names.iter().map(|name| match row.get(name) {
                        Some(crate::Binding::Absent) => Some(-1),
                        Some(crate::Binding::Present(value)) => as_int(value),
                        None => None,
                    }))
                    .collect()
            })
            .collect()
    }

    /// What a side of the value `name`, read in `layer`, binds absent.
    fn missing(name: &str, layer: Term<Any>) -> Missing {
        Missing {
            value: Term::var(name),
            cause: Term::blank(),
            layer,
            deduced: Term::blank(),
        }
    }

    async fn run_left(left: Vec<Match>, sides: Vec<(Vec<Match>, &str)>) -> Vec<Match> {
        let sides = sides
            .into_iter()
            .map(|(rows, name)| (seed(rows), missing(name, Term::blank())))
            .collect();
        left_merge_join(seed(left), sides, key, false)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
    }

    /// A side read in a layer the left rows bind gives a row the value of
    /// its layer, and Absent where only another layer holds one or none
    /// does: the row is kept with the layer it had (#1331).
    /// So too where the left rows come in no order.
    #[dialog_common::test]
    async fn it_takes_the_layer_of_a_left_merge_from_the_row() {
        let layered = |join: i64, name: &str, at: i64, layer: i64| {
            let mut row = row(join, name, at);
            row.bind(&Term::var("in"), Value::from(layer)).unwrap();
            row
        };
        let left = vec![
            layered(1, "l", 1, 7),
            layered(1, "l", 2, 8),
            layered(2, "l", 3, 7),
            layered(3, "l", 4, 7),
        ];
        let side = vec![
            layered(1, "r", 10, 6),
            layered(1, "r", 11, 7),
            layered(1, "r", 12, 7),
            layered(2, "r", 20, 8),
        ];
        let absent = missing("r", Term::var("in"));
        let mut turned = left.clone();
        turned.reverse();
        let sides = vec![(seed(side.clone()), absent)];
        let got: Vec<Match> = left_merge_join(seed(left), sides, key, false)
            .try_collect()
            .await
            .unwrap();
        let expected = vec![
            vec![Some(1), Some(1), Some(7), Some(11)],
            vec![Some(1), Some(1), Some(7), Some(12)],
            vec![Some(1), Some(2), Some(8), Some(-1)],
            vec![Some(2), Some(3), Some(7), Some(-1)],
            vec![Some(3), Some(4), Some(7), Some(-1)],
        ];
        assert_eq!(markers(&got, &["l", "in", "r"]), expected);

        let sides = vec![(seed(side), missing("r", Term::var("in")))];
        let held: Vec<Match> = held_merge_join(vec![seed(turned)], 0, sides, key)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            held.first().and_then(key),
            Some(3),
            "in the order of the left"
        );
        let mut held = markers(&held, &["l", "in", "r"]);
        held.sort();
        assert_eq!(held, expected);
    }

    /// An entity a side lacks passes with that side's field Absent; one it
    /// holds extends, once per row it holds; the left order is kept.
    #[dialog_common::test]
    async fn it_left_merges_present_absent_and_many() {
        let left: Vec<Match> = (1..=5).map(|n| row(n, "l", n)).collect();
        let r = vec![row(2, "r", 20), row(4, "r", 40)];
        let s = vec![
            row(4, "s", 41),
            row(5, "s", 50),
            row(5, "s", 51),
            row(6, "s", 60),
        ];
        let got = run_left(left.clone(), vec![(r.clone(), "r"), (s.clone(), "s")]).await;
        assert_eq!(
            markers(&got, &["l", "r", "s"]),
            vec![
                vec![Some(1), Some(1), Some(-1), Some(-1)],
                vec![Some(2), Some(2), Some(20), Some(-1)],
                vec![Some(3), Some(3), Some(-1), Some(-1)],
                vec![Some(4), Some(4), Some(40), Some(41)],
                vec![Some(5), Some(5), Some(-1), Some(50)],
                vec![Some(5), Some(5), Some(-1), Some(51)],
            ]
        );
    }

    /// Over random shapes, the left merge yields what probing every side
    /// once per left row yields, row for row.
    #[dialog_common::test]
    async fn it_matches_the_per_row_probe_over_random_shapes() {
        let mut state = 0x9e37_79b9_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for _ in 0..200 {
            let sorted =
                |next: &mut dyn FnMut(u64) -> u64, name: &str, count: u64, distinct: bool| {
                    let mut keys: Vec<i64> = (0..count).map(|_| next(12) as i64).collect();
                    keys.sort();
                    if distinct {
                        keys.dedup();
                    }
                    keys.iter()
                        .enumerate()
                        .map(|(at, k)| row(*k, name, *k * 100 + at as i64))
                        .collect::<Vec<_>>()
                };
            let left = sorted(&mut next, "l", 8, true);
            let r_count = next(8);
            let r = sorted(&mut next, "r", r_count, false);
            let s_count = next(8);
            let s = sorted(&mut next, "s", s_count, false);
            let sides = vec![(r, "r"), (s, "s")];
            let expected: Vec<Match> = left
                .iter()
                .flat_map(|row| probe_each(row, &sides))
                .collect();
            let got = run_left(left, sides).await;
            assert_eq!(
                markers(&got, &["l", "r", "s"]),
                markers(&expected, &["l", "r", "s"])
            );
        }
    }

    /// Over random shapes where the left holds several rows per key (a
    /// required cardinality-many field) and, in half the rounds, every left
    /// row and some side rows bind a shared non-key variable `v`, the left
    /// merge yields what probing every side once per left row yields, row
    /// for row. A side row that holds the key but disagrees on `v` matches
    /// nothing, as a probe with `v` pinned finds nothing.
    #[dialog_common::test]
    async fn it_matches_the_per_row_probe_with_repeated_left_keys() {
        let mut state = 0x2545_f491_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        for round in 0..300 {
            let shared = round % 2 == 1;
            let sorted = |next: &mut dyn FnMut(u64) -> u64, name: &str, share: bool| {
                let count = if name == "l" { 1 + next(10) } else { next(8) };
                let mut keys: Vec<i64> = (0..count).map(|_| next(6) as i64).collect();
                keys.sort();
                keys.iter()
                    .enumerate()
                    .map(|(at, k)| {
                        let mut row = row(*k, name, *k * 100 + at as i64);
                        if share && next(3) != 0 {
                            row.bind(&Term::var("v"), Value::from(next(2) as i64))
                                .unwrap();
                        }
                        row
                    })
                    .collect::<Vec<_>>()
            };
            let left: Vec<Match> = sorted(&mut next, "l", false)
                .into_iter()
                .map(|mut row| {
                    if shared {
                        row.bind(&Term::var("v"), Value::from(key(&row).unwrap() % 2))
                            .unwrap();
                    }
                    row
                })
                .collect();
            let r = sorted(&mut next, "r", shared);
            let s = sorted(&mut next, "s", shared);
            let sides = vec![(r, "r"), (s, "s")];
            let expected: Vec<Match> = left
                .iter()
                .flat_map(|row| probe_each(row, &sides))
                .collect();
            let got = run_left(left, sides).await;
            assert_eq!(
                markers(&got, &["l", "r", "s", "v"]),
                markers(&expected, &["l", "r", "s", "v"]),
                "round {round}: expected the left merge to match the per-row probe"
            );
        }
    }

    /// `rows`, each counted as it is read.
    fn counted(rows: Vec<Match>, read: Arc<AtomicUsize>) -> impl Selection {
        stream::iter(rows.into_iter().map(move |row| {
            read.fetch_add(1, Ordering::Relaxed);
            Ok(row)
        }))
    }

    /// Over random shapes of two to four inputs, one of them in no order
    /// and wherever it is given, keys held several times and by some inputs
    /// alone, and rows that disagree on a shared variable, the join answers
    /// what the nested loop over the inputs does, as many times.
    #[dialog_common::test]
    async fn it_matches_the_nested_loop_with_an_input_in_no_order() {
        let mut state = 0x9e37_79b9_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let tags = ["a", "b", "c", "d"];
        let mut answered = 0;
        for round in 0..600 {
            let ways = 2 + next(3) as usize;
            let unordered = next(ways as u64) as usize;
            let inputs: Vec<Vec<Match>> = (0..ways)
                .map(|input| {
                    let mut keys: Vec<i64> = (0..next(9)).map(|_| next(6) as i64).collect();
                    if input != unordered {
                        keys.sort();
                    }
                    keys.iter()
                        .enumerate()
                        .map(|(at, k)| {
                            let mut row = row(*k, tags[input], *k * 100 + at as i64);
                            if next(3) == 0 {
                                row.bind(&Term::var("v"), Value::from(next(2) as i64))
                                    .unwrap();
                            }
                            row
                        })
                        .collect()
                })
                .collect();
            let expected = nested_intersect(&inputs);
            let streams: Vec<_> = inputs.into_iter().map(seed).collect();
            let got: Vec<Match> = held_merge_join(streams, unordered, Vec::new(), key)
                .try_collect()
                .await
                .unwrap();
            let sorted = |rows: &[Match]| {
                let mut rows = markers(rows, &["a", "b", "c", "d", "v"]);
                rows.sort();
                rows
            };
            answered += got.len();
            assert_eq!(sorted(&got), sorted(&expected), "round {round}");
        }
        assert!(answered > 500, "{answered}");
    }

    /// The ordered input is read one row past the key asked for and no
    /// farther, so a caller that stops has read little of either; a key that
    /// lies before one already read is answered from what is held, all the
    /// rows of it.
    #[dialog_common::test]
    async fn it_reads_the_ordered_input_as_far_as_the_keys_asked_for() {
        let (leading, other) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let inputs: Vec<Pin<Box<dyn Selection>>> = vec![
            Box::pin(counted(
                [2, 0, 30].map(|k| row(k, "l", k)).to_vec(),
                leading.clone(),
            )),
            Box::pin(counted(
                (0..100).map(|at| row(at / 2, "r", at)).collect(),
                other.clone(),
            )),
        ];
        let mut joined = Box::pin(held_merge_join(inputs, 0, Vec::new(), key));
        let mut answered = Vec::new();
        for (rows, reads) in [(2, (2, 7)), (2, (3, 7)), (2, (3, 63))] {
            for _ in 0..rows {
                answered.push(joined.next().await.expect("a row").unwrap());
            }
            let read = (
                leading.load(Ordering::Relaxed),
                other.load(Ordering::Relaxed),
            );
            assert_eq!(read, reads);
        }
        assert!(joined.next().await.is_none());
        assert_eq!(normalize_keys(answered), [0, 0, 2, 2, 30, 30]);
    }

    /// While an ordered input waits for the network, a read that the unordered
    /// one began for its later rows goes on, and what its answer asks for is
    /// asked for beside the wait and not after it.
    #[dialog_common::test]
    async fn it_reads_on_in_the_unordered_input_while_another_waits() {
        let (stored, held) = oneshot::channel::<()>();
        let (answers, answered) = oneshot::channel::<()>();
        let asked = Arc::new(AtomicUsize::new(0));
        let asks = asked.clone();
        let leading = crate::try_stream! {
            // Its first rows are at hand, and those after them are read in
            // the store, whose answer says what is to be fetched.
            for at in 0..4 {
                yield row(at, "l", at);
            }
            held.await.expect("the store answers");
            asks.fetch_add(1, Ordering::Relaxed);
            yield row(4, "l", 4);
        };
        let other = crate::try_stream! {
            for at in 0..3 {
                yield row(at, "r", at);
            }
            answered.await.expect("the network answers");
            for at in 3..5 {
                yield row(at, "r", at);
            }
        };
        let inputs: Vec<Pin<Box<dyn Selection>>> = vec![Box::pin(leading), Box::pin(other)];
        let mut joined = Box::pin(held_merge_join(inputs, 0, Vec::new(), key));
        let mut rows = Vec::new();
        for _ in 0..2 {
            rows.push(joined.next().await.expect("a row").unwrap());
        }
        assert!(poll!(joined.next()).is_pending(), "the other input waits");
        assert_eq!(asked.load(Ordering::Relaxed), 0);
        stored.send(()).expect("the store is read");
        assert!(poll!(joined.next()).is_pending(), "it waits still");
        assert_eq!(
            asked.load(Ordering::Relaxed),
            1,
            "asked for beside the wait"
        );
        answers.send(()).expect("the network is waited for");
        while let Some(row) = joined.next().await {
            rows.push(row.unwrap());
        }
        assert_eq!(normalize_keys(rows), [0, 1, 2, 3, 4]);
    }

    /// What goes wrong in a row that was read while another input waited is
    /// told after the rows before it.
    #[dialog_common::test]
    async fn it_tells_an_error_read_ahead_after_the_rows_before_it() {
        let (answers, answered) = oneshot::channel::<()>();
        let leading = stream::iter((0..4).map(|at| Ok(row(at, "l", at))))
            .chain(stream::iter([Err(EvaluationError::Store("broken".into()))]));
        let other = crate::try_stream! {
            for at in 0..3 {
                yield row(at, "r", at);
            }
            answered.await.expect("the network answers");
            for at in 3..5 {
                yield row(at, "r", at);
            }
        };
        let inputs: Vec<Pin<Box<dyn Selection>>> = vec![Box::pin(leading), Box::pin(other)];
        let mut joined = Box::pin(held_merge_join(inputs, 0, Vec::new(), key));
        let mut rows = Vec::new();
        for _ in 0..2 {
            rows.push(joined.next().await.expect("a row").unwrap());
        }
        assert!(poll!(joined.next()).is_pending(), "the other input waits");
        answers.send(()).expect("the network is waited for");
        for _ in 2..4 {
            rows.push(joined.next().await.expect("a row").unwrap());
        }
        assert_eq!(normalize_keys(rows), [0, 1, 2, 3]);
        assert!(matches!(
            joined.next().await,
            Some(Err(EvaluationError::Store(_)))
        ));
        assert!(joined.next().await.is_none());
    }

    /// With optional sides, over random shapes, each row of what the inputs
    /// join to is extended as a probe of every side for it would extend it.
    #[dialog_common::test]
    async fn it_matches_the_per_row_probe_with_an_input_in_no_order() {
        let mut state = 0x6c07_8965_u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let (mut absent, mut present) = (0, 0);
        for round in 0..400 {
            let unordered = next(2) as usize;
            let mut rows = |name: &str, ordered: bool, share: bool| {
                let mut keys: Vec<i64> = (0..next(8)).map(|_| next(6) as i64).collect();
                if ordered {
                    keys.sort();
                }
                keys.iter()
                    .enumerate()
                    .map(|(at, k)| {
                        let mut row = row(*k, name, *k * 100 + at as i64);
                        if share && next(3) == 0 {
                            row.bind(&Term::var("v"), Value::from(next(2) as i64))
                                .unwrap();
                        }
                        row
                    })
                    .collect::<Vec<_>>()
            };
            let inputs = vec![
                rows("l", unordered != 0, true),
                rows("m", unordered != 1, true),
            ];
            let sides = vec![(rows("r", true, true), "r"), (rows("s", true, false), "s")];
            let expected: Vec<Match> = nested_intersect(&inputs)
                .iter()
                .flat_map(|row| probe_each(row, &sides))
                .collect();
            let got: Vec<Match> = held_merge_join(
                inputs.into_iter().map(seed).collect(),
                unordered,
                sides
                    .into_iter()
                    .map(|(rows, name)| (seed(rows), missing(name, Term::blank())))
                    .collect(),
                key,
            )
            .try_collect()
            .await
            .unwrap();
            let sorted = |rows: &[Match]| {
                let mut rows = markers(rows, &["l", "m", "r", "s", "v"]);
                rows.sort();
                rows
            };
            let got = sorted(&got);
            absent += got.iter().filter(|row| row[3] == Some(-1)).count();
            present += got.iter().filter(|row| row[3] != Some(-1)).count();
            assert_eq!(got, sorted(&expected), "round {round}");
        }
        assert!(absent > 100 && present > 100, "{absent} {present}");
    }
}
