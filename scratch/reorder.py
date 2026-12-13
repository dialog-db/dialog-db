from pathlib import Path
p = Path("rust/dialog-notation/tests/layered_todo.rs")
s = p.read_text()
old_a = '''    // Reordering: review moved below draft trades their ranks, and
    // draft's title wins T; moved up again, review's does. The two
    // sidebar rows are placed, not drawn again.
    let mut moved = at.layer_nodes("memory:review")?;
    moved.extend(at.layer_nodes("memory:draft")?);
    moved.extend(at.todo_nodes(&t)?);
    let ops = at.on_layer("memory:review", "lower").await?;
    within(&ops, &moved, "lowering review")?;
    let counted = count(&ops);
    ensure!(
        counted.place >= 1 && counted.create == 0 && counted.remove == 0,
        "lowering places the moved rows: {counted}"
    );
'''
new_a = '''    // Reordering: review moved below draft trades their ranks, and
    // draft's title wins T; moved up again, review's does. The sidebar
    // lists its layers by the key each stands under, so the two layers
    // trade keys: the two rows under those keys are set to what the
    // other showed, and T's row to the title elected now. Nothing is
    // made, removed or placed, and nothing else is touched. (A reorder
    // as a `Place` of the same node is a known gap of the mount:
    // `design/views/direction.md`, "Known gap: a row's identity is its
    // key".)
    let mut moved = at.layer_nodes("memory:review")?;
    moved.extend(at.layer_nodes("memory:draft")?);
    moved.extend(at.todo_nodes(&t)?);
    let ops = at.on_layer("memory:review", "lower").await?;
    within(&ops, &moved, "lowering review")?;
    let counted = count(&ops);
    ensure!(
        counted == Count { set: counted.set, ..Count::default() } && counted.set > 0,
        "lowering sets the two rows: {counted}"
    );
'''
assert old_a in s
s = s.replace(old_a, new_a)
old_b = '''    let ops = at.on_layer("memory:review", "raise").await?;
    let counted = count(&ops);
    ensure!(
        counted.place >= 1 && counted.create == 0 && counted.remove == 0,
        "raising places the moved rows: {counted}"
    );
'''
new_b = '''    let ops = at.on_layer("memory:review", "raise").await?;
    within(&ops, &moved, "raising review")?;
    let counted = count(&ops);
    ensure!(
        counted == Count { set: counted.set, ..Count::default() } && counted.set > 0,
        "raising sets the two rows: {counted}"
    );
'''
assert old_b in s
s = s.replace(old_b, new_b)
s = s.replace('"(select (cfg:sidebar :sidebar/at ?at))"', '"(select (cfg:sidebar :sidebar/at {?key ?layer}))"')
p.write_text(s)
