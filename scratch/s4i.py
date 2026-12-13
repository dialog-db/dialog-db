p='rust/dialog-notation/tests/layered_todo.rs'
s=open(p).read()
def rep(a,b,count=1):
    global s
    assert s.count(a)==count, (a, s.count(a))
    s=s.replace(a,b)
rep('''    // Reordering: review moved below draft trades their ranks, and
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
        counted
            == Count {
                set: counted.set,
                ..Count::default()
            }
            && counted.set > 0,
        "lowering sets the two rows: {counted}"
    );
    assert_eq!(at.labels()?, ["Base", "review", "draft"]);''','''    // Reordering: review moved below draft trades their ranks, and
    // draft's title wins T; moved up again, review's does. A layer's row
    // is told apart by the layer and stands in the order of its rank
    // (`key: ?layer by: ?rank`), so a trade of ranks moves a row, which
    // stays the row it was: a row is placed again, each row's rank is
    // set, and T's row is set to the title elected now. Nothing is made
    // or removed, and nothing else is touched.
    let review = at.layer_nodes("memory:review")?;
    let draft = at.layer_nodes("memory:draft")?;
    let mut moved = review.clone();
    moved.extend(draft.iter().copied());
    moved.extend(at.todo_nodes(&t)?);
    let ops = at.on_layer("memory:review", "lower").await?;
    within(&ops, &moved, "lowering review")?;
    let counted = count(&ops);
    ensure!(
        counted
            == Count {
                set: counted.set,
                place: counted.place,
                ..Count::default()
            }
            && counted.set > 0
            && counted.place > 0,
        "lowering moves a row and sets the two: {counted}"
    );
    assert_eq!(at.labels()?, ["Base", "review", "draft"]);
    assert_eq!(
        (at.layer_nodes("memory:review")?, at.layer_nodes("memory:draft")?),
        (review.clone(), draft.clone()),
        "each layer keeps its row's nodes through the move"
    );''')
rep('''    let ops = at.on_layer("memory:review", "raise").await?;
    within(&ops, &moved, "raising review")?;
    let counted = count(&ops);
    ensure!(
        counted
            == Count {
                set: counted.set,
                ..Count::default()
            }
            && counted.set > 0,
        "raising sets the two rows: {counted}"
    );''','''    let ops = at.on_layer("memory:review", "raise").await?;
    within(&ops, &moved, "raising review")?;
    let counted = count(&ops);
    ensure!(
        counted
            == Count {
                set: counted.set,
                place: counted.place,
                ..Count::default()
            }
            && counted.set > 0
            && counted.place > 0,
        "raising moves a row and sets the two: {counted}"
    );
    assert_eq!(
        (at.layer_nodes("memory:review")?, at.layer_nodes("memory:draft")?),
        (review, draft),
        "each layer keeps its row's nodes through the move back"
    );''')
rep('''    let ranks = at.rows("(select (?layer :layer/rank ?rank))").await?;
    let sidebar = at
        .rows("(select (cfg:sidebar :sidebar/at {?key ?layer}))")
        .await?;
''','''    let ranks = at.rows("(select (?layer :layer/rank ?rank))").await?;
''')
rep('''    assert_eq!(at.rows("(select (?layer :layer/rank ?rank))").await?, ranks);
    assert_eq!(
        at.rows("(select (cfg:sidebar :sidebar/at {?key ?layer}))")
            .await?,
        sidebar
    );
''','''    assert_eq!(at.rows("(select (?layer :layer/rank ?rank))").await?, ranks);
''')
open(p,'w').write(s)
