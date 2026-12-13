import os

here = os.path.dirname(os.path.abspath(__file__))
os.chdir(os.path.join(here, "..", "rust", "dialog-notation"))


def edit(path, old, new):
    s = open(path).read()
    assert s.count(old) == 1, (path, s.count(old), old[:120])
    s = s.replace(old, new, 1)
    open(path, "w").write(s)


P = "src/view/mount.rs"
edit(P, """    /// How many rows are held at each place, a depth and a key: what a
    /// move asks of the rows held, kept as they come and go.
    standing: HashMap<(usize, RowKey), usize>,
}""", """    /// How many rows are held at each place, a depth and a key: what a
    /// move asks of the rows held, kept as they come and go.
    standing: HashMap<(usize, RowKey), usize>,
    /// The order of each row held whose level is ordered
    /// ([`Chain::order`]).
    orders: BTreeMap<Path, RowKey>,
}""")
edit(P, """/// The sibling of the same chain before `path`, in key order.
fn before(rows: &BTreeMap<Path, Holes>, path: &[Step]) -> Option<RowKey> {
    let (last, parent) = path.split_last()?;
    rows.range(..path.to_vec())
        .rev()
        .filter(|(held, _)| held.len() == path.len() && held.starts_with(parent))
        .find(|(held, _)| held.last().is_some_and(|step| step.chain == last.chain))
        .and_then(|(held, _)| held.last().map(|step| step.key.clone()))
}""", """/// The sibling of the same chain before `path`: in key order, or where
/// its level is ordered, in the order of `orders` and then of keys.
fn before(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    path: &[Step],
) -> Option<RowKey> {
    before_where(rows, orders, path, |_| true)
}

/// [`before`], among the siblings `keep` keeps.
fn before_where(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    path: &[Step],
    keep: impl Fn(&Path) -> bool,
) -> Option<RowKey> {
    let (last, parent) = path.split_last()?;
    let Some(order) = orders.get(path) else {
        return rows
            .range(..path.to_vec())
            .rev()
            .filter(|(held, _)| held.len() == path.len() && held.starts_with(parent))
            .filter(|(held, _)| keep(held))
            .find(|(held, _)| held.last().is_some_and(|step| step.chain == last.chain))
            .and_then(|(held, _)| held.last().map(|step| step.key.clone()));
    };
    let mine = (order, &last.key);
    subtree(rows, parent)
        .filter(|(held, _)| {
            held.len() == path.len()
                && held.last().is_some_and(|step| step.chain == last.chain)
                && keep(held)
        })
        .filter_map(|(held, _)| {
            let step = held.last()?;
            let at = (orders.get(held)?, &step.key);
            (at < mine).then_some(at)
        })
        .max()
        .map(|(_, key)| key.clone())
}

/// Where `path` stands among what is held, as a key that sorts rows as
/// they are shown: for each step from the root, its chain, its order
/// where its level is ordered, and its key.
fn display(orders: &BTreeMap<Path, RowKey>, path: &[Step]) -> Vec<(usize, Option<RowKey>, RowKey)> {
    (1..=path.len())
        .map(|length| {
            let step = &path[length - 1];
            (
                step.chain,
                orders.get(&path[..length]).cloned(),
                step.key.clone(),
            )
        })
        .collect()
}""")
edit(P, """            rows: BTreeMap::new(),
            standing: HashMap::new(),
        })""", """            rows: BTreeMap::new(),
            standing: HashMap::new(),
            orders: BTreeMap::new(),
        })""")
edit(P, """    /// The chain whose level a row at `depth` of `chain` is of.""", """    /// The order of the row at `path`, holding `holes`, where its level is
    /// ordered: the values of the holes [`Chain::order`] names.
    fn order_of(&self, path: &[Step], holes: &Holes) -> Option<RowKey> {
        let step = path.last()?;
        let fields = self.chains.get(step.chain)?.order.get(path.len() - 1)?;
        if fields.is_empty() {
            return None;
        }
        Some(RowKey::new(fields.iter().map(|field| {
            (
                field.as_str(),
                holes.get(field).cloned().flatten(),
            )
        })))
    }

    /// The chain whose level a row at `depth` of `chain` is of.""")
edit(P, """                if let Some(holes) = self.rows.remove(&held) {
                    self.unplace(&held);
                    gone.insert(held, holes);
                }""", """                if let Some(holes) = self.rows.remove(&held) {
                    self.unplace(&held);
                    self.orders.remove(&held);
                    gone.insert(held, holes);
                }""")
edit(P, """        for (path, holes) in &sets {
            if let Some(held) = self.rows.get_mut(path) {
                held.extend(holes.clone());
            }
        }
        let rows = &self.rows;
""", """        for (path, holes) in &sets {
            if let Some(held) = self.rows.get_mut(path) {
                held.extend(holes.clone());
            }
        }
        // Each row's order, where its level is ordered. A row held before
        // the frame whose order a set changed moves, and stays the row it
        // was.
        let mut reordered: Vec<Path> = Vec::new();
        for path in asserted.keys().chain(sets.iter().map(|(path, _)| path)) {
            let Some(order) = self
                .rows
                .get(path)
                .and_then(|holes| self.order_of(path, holes))
            else {
                continue;
            };
            let was = self.orders.insert(path.clone(), order.clone());
            if !asserted.contains_key(path)
                && was.is_some_and(|was| was != order)
                && !reordered.contains(path)
            {
                reordered.push(path.clone());
            }
        }
        let rows = &self.rows;
        let orders = &self.orders;
""")
edit(P, """        // Parents before children, siblings in key order: each insert's
        // parent and sibling are in place before it.
        let mut moved: BTreeSet<Path> = BTreeSet::new();
        for (path, holes) in &asserted {
            if under(&moved, path) {
                continue;
            }""", """        // A row whose order changed, in the order rows are shown: each
        // after the sibling before it of those held before the frame, so
        // that what the frame adds goes in around it after.
        reordered.sort_by_cached_key(|path| display(orders, path));
        for path in &reordered {
            edits.push(Edit::Move {
                from: path.clone(),
                to: path.clone(),
                after: before_where(rows, orders, path, |held| !asserted.contains_key(held)),
            });
        }
        // Parents before children, siblings in the order they are shown:
        // each insert's parent and sibling are in place before it.
        let mut moved: BTreeSet<Path> = BTreeSet::new();
        let mut inserting: Vec<(&Path, &Holes)> = asserted.iter().collect();
        if !orders.is_empty() {
            inserting.sort_by_cached_key(|(path, _)| display(orders, path));
        }
        for (path, holes) in inserting {
            if under(&moved, path) {
                continue;
            }""")
edit(P, """                    edits.push(Edit::Move {
                        from: from.clone(),
                        to: path.clone(),
                        after: before(rows, path),
                    });
                    carry(rows, &gone, from, path, &mut edits);""", """                    edits.push(Edit::Move {
                        from: from.clone(),
                        to: path.clone(),
                        after: before(rows, orders, path),
                    });
                    carry(rows, orders, &gone, from, path, &mut edits);""")
edit(P, """                None => edits.push(Edit::Insert {
                    path: path.clone(),
                    after: before(rows, path),
                    holes: holes.clone(),
                }),""", """                None => edits.push(Edit::Insert {
                    path: path.clone(),
                    after: before(rows, orders, path),
                    holes: holes.clone(),
                }),""")
edit(P, """fn carry(
    rows: &BTreeMap<Path, Holes>,
    gone: &BTreeMap<Path, Holes>,""", """fn carry(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    gone: &BTreeMap<Path, Holes>,""")
edit(P, """    for (path, holes) in now {
        if !carried.contains_key(path) {
            edits.push(Edit::Insert {
                path: path.clone(),
                after: before(rows, path),
                holes: holes.clone(),
            });
        }
    }""", """    let mut inserting: Vec<(&Path, &Holes)> = now
        .into_iter()
        .filter(|(path, _)| !carried.contains_key(*path))
        .collect();
    if !orders.is_empty() {
        inserting.sort_by_cached_key(|(path, _)| display(orders, path));
    }
    for (path, holes) in inserting {
        edits.push(Edit::Insert {
            path: path.clone(),
            after: before(rows, orders, path),
            holes: holes.clone(),
        });
    }""")
print("ok")
