//! Rows told apart by all that they show, the rows below them too.
//!
//! Such a row is another rule's value, placed whole (`... (distinct ?card)`).
//! No chain says whether two of them are alike: a chain's rows are told apart
//! by their keys, and the lists of a card are chains of their own. The mount
//! holds the rows of every chain, so it compares them here, after each frame,
//! and reads nothing for it. Of the rows alike it draws the first; the others
//! are held and are no receiver's until they differ.

use std::collections::{BTreeMap, BTreeSet};

use super::{Edit, Holes, Mount, Path, RowKey, Step, before_where, changed, rehome, subtree};

/// Rows of one repeat under one parent that show the same.
type Alike = (Path, usize, Vec<u8>);

/// What each row that is told apart whole shows, and which of them are held
/// and not drawn.
#[derive(Debug, Default)]
pub(super) struct Wholes {
    /// What each shows, as bytes.
    shows: BTreeMap<Path, Vec<u8>>,
    /// The rows that show the same.
    alike: BTreeMap<Alike, BTreeSet<RowKey>>,
    /// The rows a receiver does not hold. One under such a row is not held
    /// either, whether it is named here or not.
    hidden: BTreeSet<Path>,
}

impl Wholes {
    /// Forget the row at `path`, and say whose fellow it was.
    fn forget(&mut self, path: &[Step]) -> Option<Alike> {
        let shows = self.shows.remove(path)?;
        let (step, parent) = path.split_last()?;
        let alike = (parent.to_vec(), step.chain, shows);
        if let Some(keys) = self.alike.get_mut(&alike) {
            keys.remove(&step.key);
            if keys.is_empty() {
                self.alike.remove(&alike);
            }
        }
        Some(alike)
    }

    /// Keep that the row at `path` shows `shows`.
    fn keep(&mut self, path: &[Step], shows: Vec<u8>) -> Option<Alike> {
        let (step, parent) = path.split_last()?;
        self.shows.insert(path.to_vec(), shows.clone());
        let alike = (parent.to_vec(), step.chain, shows);
        self.alike
            .entry(alike.clone())
            .or_default()
            .insert(step.key.clone());
        Some(alike)
    }
}

/// The paths of `set` at or under `path`.
fn at_or_under(set: &BTreeSet<Path>, path: &[Step]) -> Vec<Path> {
    set.range(path.to_vec()..)
        .take_while(|held| held.starts_with(path))
        .cloned()
        .collect()
}

/// Whether `path` is one of `hidden` or under one.
fn is_hidden(hidden: &BTreeSet<Path>, path: &[Step]) -> bool {
    super::under(hidden, path)
}

/// The path of the row above the one at `path`.
fn above(path: &[Step]) -> &[Step] {
    path.split_last().map_or(&[], |(_, parent)| parent)
}

/// Put `bytes` in `into`, after how many there are.
fn put(into: &mut Vec<u8>, bytes: &[u8]) {
    into.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    into.extend_from_slice(bytes);
}

/// A row below another while what that one shows is put together: its chain,
/// where it stands in its repeat, and what it shows.
type Below = (usize, Option<RowKey>, RowKey, Vec<u8>);

impl Mount {
    /// Whether the row at `path` is told apart by all that it shows.
    fn is_whole(&self, path: &[Step]) -> bool {
        path.last()
            .and_then(|step| self.chains.get(step.chain))
            .and_then(|chain| chain.whole.get(path.len() - 1))
            .is_some_and(|whole| *whole)
    }

    /// What the row at `path` shows, the rows below it too: two rows of one
    /// repeat are drawn the same exactly where this is the same.
    ///
    /// It is put together anew whenever something below the row changes. A row
    /// that holds a whole page is so read through at each change of the page.
    fn shows(&self, path: &[Step]) -> Vec<u8> {
        let mut below: BTreeMap<&[Step], Vec<Below>> = BTreeMap::new();
        let held: Vec<(&Path, &Holes)> = subtree(&self.rows, path).collect();
        // Each row after the rows below it.
        for (held, holes) in held.into_iter().rev() {
            let Some((step, parent)) = held.split_last() else {
                continue;
            };
            let rows = below.remove(held.as_slice()).unwrap_or_default();
            // What a row gathers of these is a hole of its own.
            if self.gathered(held) {
                continue;
            }
            let shows = self.shows_with(held, holes, rows);
            if held.len() == path.len() {
                return shows;
            }
            let order = self.orders.get(held).cloned();
            below
                .entry(parent)
                .or_default()
                .push((step.chain, order, step.key.clone(), shows));
        }
        Vec::new()
    }

    /// What the row at `path` with `holes` shows, over the rows `below` it.
    fn shows_with(&self, path: &[Step], holes: &Holes, mut below: Vec<Below>) -> Vec<u8> {
        let mut shows = Vec::new();
        let unshown = path
            .last()
            .and_then(|step| self.chains.get(step.chain))
            .and_then(|chain| chain.unshown.get(path.len() - 1));
        for (field, value) in self.filled(path, holes) {
            if value.is_some() && !unshown.is_some_and(|unshown| unshown.contains(&field)) {
                put(&mut shows, field.as_bytes());
                put(&mut shows, RowKey::new([("", value)]).bytes());
            }
        }
        below.sort();
        let mut repeats: BTreeMap<usize, Vec<Vec<u8>>> = BTreeMap::new();
        let mut sets: BTreeSet<usize> = BTreeSet::new();
        for (chain, order, _, row) in below {
            if order.is_none() {
                sets.insert(chain);
            }
            repeats.entry(chain).or_default().push(row);
        }
        for (chain, mut rows) in repeats {
            // A set shows its rows whatever tells them apart, and of rows
            // told apart whole it draws one of those alike.
            if sets.contains(&chain) {
                rows.sort();
            }
            let whole = self.chains[chain].whole.get(path.len());
            if whole.is_some_and(|whole| *whole) {
                rows.dedup();
            }
            let mut all = Vec::new();
            for row in rows {
                put(&mut all, &row);
            }
            // No field is named so: what follows is a repeat.
            put(&mut shows, &[0]);
            put(&mut shows, &(chain as u64).to_be_bytes());
            put(&mut shows, &all);
        }
        shows
    }

    /// Bring what is kept of the rows told apart whole up to the rows held,
    /// after `edits`, and say which a receiver holds no more or not yet.
    fn compared(&mut self, edits: &[Edit]) -> BTreeSet<Path> {
        let mut touched: BTreeSet<Path> = BTreeSet::new();
        for edit in edits {
            let (gone, now) = match edit {
                Edit::Insert { path, .. } | Edit::Set { path, .. } => (None, Some(path)),
                Edit::Move { from, to, .. } => (Some(from), Some(to)),
                Edit::Remove { path } => (Some(path), None),
            };
            for path in gone.into_iter().chain(now) {
                for length in 1..=path.len() {
                    if self.is_whole(&path[..length]) {
                        touched.insert(path[..length].to_vec());
                    }
                }
            }
            if let Some(gone) = gone {
                let under = self.wholes.shows.range(gone.clone()..);
                touched.extend(
                    under
                        .take_while(|(held, _)| held.starts_with(gone))
                        .map(|(held, _)| held.clone()),
                );
            }
            if let Edit::Move { to, .. } = edit {
                let under = subtree(&self.rows, to).map(|(held, _)| held);
                touched.extend(under.filter(|held| self.is_whole(held)).cloned());
            }
        }
        let mut hidden = self.wholes.hidden.clone();
        let mut changed: BTreeSet<Alike> = BTreeSet::new();
        for path in touched {
            hidden.remove(&path);
            changed.extend(self.wholes.forget(&path));
            if self.rows.contains_key(&path) {
                let shows = self.shows(&path);
                changed.extend(self.wholes.keep(&path, shows));
            }
        }
        for alike in changed {
            let Some(keys) = self.wholes.alike.get(&alike) else {
                continue;
            };
            let (parent, chain, _) = alike;
            for (at, key) in keys.iter().enumerate() {
                let mut path = parent.clone();
                path.push(Step {
                    chain,
                    key: key.clone(),
                });
                match at {
                    0 => hidden.remove(&path),
                    _ => hidden.insert(path),
                };
            }
        }
        hidden
    }

    /// `edits` as a receiver takes them: of the rows alike in all that they
    /// show it holds the first.
    pub(super) fn drawn(&mut self, edits: Vec<Edit>) -> Vec<Edit> {
        if edits.is_empty() || !self.chains.iter().any(|chain| chain.whole.contains(&true)) {
            return edits;
        }
        let hidden = self.compared(&edits);
        // The rows the receiver does not hold as the edits go, and those
        // that no edit has brought yet.
        let mut off = std::mem::take(&mut self.wholes.hidden);
        let mut coming: BTreeSet<Path> = edits
            .iter()
            .filter_map(|edit| match edit {
                Edit::Insert { path, .. } => Some(path.clone()),
                Edit::Move { from, to, .. } if from != to => Some(to.clone()),
                _ => None,
            })
            .collect();
        let mut out = Vec::with_capacity(edits.len());
        for edit in edits {
            match edit {
                Edit::Insert { path, after, holes } => {
                    coming.remove(&path);
                    if is_hidden(&off, above(&path)) {
                        continue;
                    }
                    // One that comes for a row alike to it waits, and that
                    // row moves to be it ([`settle`](Self::settle)).
                    if hidden.contains(&path) || self.replaces(&path, &hidden, &off, &coming) {
                        off.insert(path);
                        continue;
                    }
                    let after = self.follows(&path, after, &off, &coming);
                    out.push(Edit::Insert { path, after, holes });
                }
                Edit::Set { path, holes } => {
                    if !is_hidden(&off, &path) {
                        out.push(Edit::Set { path, holes });
                    }
                }
                Edit::Remove { path } => {
                    let held = !is_hidden(&off, &path);
                    for under in at_or_under(&off, &path) {
                        off.remove(&under);
                    }
                    if held {
                        out.push(Edit::Remove { path });
                    }
                }
                Edit::Move { from, to, after } => {
                    coming.remove(&to);
                    let held = !is_hidden(&off, &from);
                    let under = at_or_under(&off, &from);
                    for under in &under {
                        off.remove(under);
                    }
                    let lands = !is_hidden(&off, above(&to));
                    if held && lands && !hidden.contains(&to) {
                        off.extend(under.iter().map(|under| rehome(under, &from, &to)));
                        let after = self.follows(&to, after, &off, &coming);
                        out.push(Edit::Move { from, to, after });
                        continue;
                    }
                    if held {
                        out.push(Edit::Remove { path: from });
                    }
                    if lands {
                        off.insert(to);
                    }
                }
            }
        }
        self.settle(&hidden, off, &mut out);
        self.wholes.hidden = hidden;
        out
    }

    /// Whether the row at `path` is drawn in place of one that the receiver
    /// holds, alike to it.
    fn replaces(
        &self,
        path: &[Step],
        hidden: &BTreeSet<Path>,
        off: &BTreeSet<Path>,
        coming: &BTreeSet<Path>,
    ) -> bool {
        let Some(alike) = self.fellows(path) else {
            return false;
        };
        let keys = self.wholes.alike.get(&alike).into_iter().flatten();
        keys.map(|key| {
            let mut other = alike.0.clone();
            other.push(Step {
                chain: alike.1,
                key: key.clone(),
            });
            other
        })
        .any(|other| hidden.contains(&other) && !off.contains(&other) && !coming.contains(&other))
    }

    /// The sibling the row at `path` follows at a receiver that holds
    /// neither the rows `off` nor the ones `coming`, where at one that holds
    /// every row it follows `after`.
    fn follows(
        &self,
        path: &[Step],
        after: Option<RowKey>,
        off: &BTreeSet<Path>,
        coming: &BTreeSet<Path>,
    ) -> Option<RowKey> {
        let after = after?;
        let mut sibling = above(path).to_vec();
        sibling.push(Step {
            chain: path.last()?.chain,
            key: after.clone(),
        });
        match off.contains(&sibling) {
            true => self.behind(path, |held| off.contains(held) || coming.contains(held)),
            false => Some(after),
        }
    }

    /// The sibling before the row at `path`, of those that are not `absent`.
    fn behind(&self, path: &[Step], absent: impl Fn(&Path) -> bool) -> Option<RowKey> {
        before_where(&self.rows, &self.orders, path, |held| !absent(held))
    }

    /// Take a receiver that holds every row but those `off` to one that
    /// holds every row but those `hidden`. Where one of two rows alike goes
    /// and the other comes, the one moves to be the other and stays the
    /// element it was.
    fn settle(&self, hidden: &BTreeSet<Path>, mut off: BTreeSet<Path>, out: &mut Vec<Edit>) {
        let goes: Vec<Path> = hidden.difference(&off).cloned().collect();
        let mut comes: Vec<Path> = off.difference(hidden).cloned().collect();
        // A row above comes with what is below it.
        comes.sort_by_key(Vec::len);
        let mut left: BTreeMap<Alike, Path> = goes
            .iter()
            .filter(|path| !is_hidden(&off, path))
            .filter_map(|path| Some((self.fellows(path)?, path.clone())))
            .collect();
        for path in comes {
            // It came with the row above it, or that one is not drawn.
            if !off.contains(&path) || is_hidden(&off, above(&path)) {
                continue;
            }
            let from = self.fellows(&path).and_then(|alike| left.remove(&alike));
            let mut were: BTreeMap<Path, Holes> = BTreeMap::new();
            if let Some(from) = &from {
                for (held, holes) in subtree(&self.rows, from) {
                    if !is_hidden(&off, held) && !self.gathered(held) {
                        were.insert(rehome(held, from, &path), self.filled(held, holes));
                    }
                }
                off.insert(from.clone());
            }
            let after = self.behind(&path, |held| off.contains(held));
            if let Some(from) = from {
                out.push(Edit::Move {
                    from,
                    to: path.clone(),
                    after: after.clone(),
                });
            }
            for under in at_or_under(&off, &path) {
                off.remove(&under);
            }
            let under = hidden.range(path.clone()..);
            off.extend(under.take_while(|held| held.starts_with(&path)).cloned());
            self.bring(&path, after, &were, &off, out);
        }
        for path in goes {
            if !is_hidden(&off, &path) {
                off.insert(path.clone());
                out.push(Edit::Remove { path });
            }
        }
    }

    /// Bring the row at `path` and what is below it to a receiver that holds
    /// the rows `were` of them.
    fn bring(
        &self,
        path: &[Step],
        after: Option<RowKey>,
        were: &BTreeMap<Path, Holes>,
        off: &BTreeSet<Path>,
        out: &mut Vec<Edit>,
    ) {
        let mut rows: Vec<(&Path, &Holes)> = subtree(&self.rows, path)
            .filter(|(held, _)| !is_hidden(off, held) && !self.gathered(held))
            .collect();
        rows.sort_by_cached_key(|(held, _)| super::display(&self.orders, held));
        let now: BTreeSet<&Path> = rows.iter().map(|(held, _)| *held).collect();
        let mut gone: BTreeSet<Path> = BTreeSet::new();
        for held in were.keys() {
            if !now.contains(held) && !super::under(&gone, held) {
                out.push(Edit::Remove { path: held.clone() });
                gone.insert(held.clone());
            }
        }
        for (held, holes) in rows {
            let holes = self.filled(held, holes);
            if let Some(was) = were.get(held) {
                let differ = changed(was, &holes);
                if !differ.is_empty() {
                    out.push(Edit::Set {
                        path: held.clone(),
                        holes: differ,
                    });
                }
                // Each row it stays with goes behind the one before it.
                if self.orders.contains_key(held) && held.as_slice() != path {
                    out.push(Edit::Move {
                        from: held.clone(),
                        to: held.clone(),
                        after: self.behind(held, |other| off.contains(other)),
                    });
                }
                continue;
            }
            let after = match held.as_slice() == path {
                true => after.clone(),
                false => self.behind(held, |other| off.contains(other)),
            };
            out.push(Edit::Insert {
                path: held.clone(),
                after,
                holes,
            });
        }
    }

    /// `holes`, of the row at `path`, and what it gathers as holes of its own.
    fn filled(&self, path: &[Step], holes: &Holes) -> Holes {
        let mut holes = holes.clone();
        for chain in self.gathering(path) {
            if let (Some(gathered), Some(value)) = (
                self.chains[chain].gathered.as_ref(),
                self.gathers.get(&(path.to_vec(), chain)),
            ) {
                holes.insert(gathered.hole.clone(), value.clone());
            }
        }
        holes
    }

    /// Which rows the row at `path` is alike to.
    fn fellows(&self, path: &[Step]) -> Option<Alike> {
        let shows = self.wholes.shows.get(path)?;
        let (step, parent) = path.split_last()?;
        Some((parent.to_vec(), step.chain, shows.clone()))
    }
}
