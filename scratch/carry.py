p = "rust/dialog-notation/src/view/mount.rs"
s = open(p).read()
def rep(a, b):
    global s
    assert a in s, a[:70]
    s = s.replace(a, b, 1)

rep("""        let rows = &self.rows;
        let orders = &self.orders;
""", """        // The order each row a move carries stood in before the frame.
        let mut carried_orders: BTreeMap<Path, RowKey> = BTreeMap::new();
        for (path, holes) in &gone {
            if let Some(order) = self.order_of(path, holes) {
                carried_orders.insert(path.clone(), order);
            }
        }
        let rows = &self.rows;
        let orders = &self.orders;
""")
rep("""                    carry(rows, orders, &gone, from, path, &mut edits);""",
"""                    carry(rows, orders, &carried_orders, &gone, from, path, &mut edits);""")
rep("""/// Edit what a move carried from `from` into what `to` holds now.
fn carry(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    gone: &BTreeMap<Path, Holes>,
    from: &[Step],
    to: &[Step],
    edits: &mut Vec<Edit>,
) {
    let carried: BTreeMap<Path, &Holes> = subtree(gone, from)
        .map(|(held, holes)| (rehome(held, from, to), holes))
        .collect();""",
"""/// Edit what a move carried from `from` into what `to` holds now: a row
/// it carries whose order changed moves where its order puts it, after
/// the sibling before it of those it carried, so what is inserted goes
/// in around it after; then each row's holes are set, and what it no
/// longer holds removed and what it holds new inserted.
fn carry(
    rows: &BTreeMap<Path, Holes>,
    orders: &BTreeMap<Path, RowKey>,
    were: &BTreeMap<Path, RowKey>,
    gone: &BTreeMap<Path, Holes>,
    from: &[Step],
    to: &[Step],
    edits: &mut Vec<Edit>,
) {
    let carried: BTreeMap<Path, &Holes> = subtree(gone, from)
        .map(|(held, holes)| (rehome(held, from, to), holes))
        .collect();
    let mut reordered: Vec<&Path> = subtree(gone, from)
        .filter_map(|(held, _)| {
            let path = rehome(held, from, to);
            let now = orders.get(&path)?;
            let (moved, _) = carried.get_key_value(&path)?;
            (rows.contains_key(&path) && were.get(held) != Some(now)).then_some(moved)
        })
        .collect();
    reordered.sort_by_cached_key(|path| display(orders, path));
    for path in reordered {
        edits.push(Edit::Move {
            from: path.clone(),
            to: path.clone(),
            after: before_where(rows, orders, path, |held| carried.contains_key(held)),
        });
    }""")
open(p, "w").write(s)
print("ok")
