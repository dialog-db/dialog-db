p = 'rust/dialog-notation/tests/conformance.rs'
s = open(p).read()

def rep(a, b, count=1):
    global s
    assert s.count(a) == count, (s.count(a), a)
    s = s.replace(a, b)

start = s.index('/// The rows of one part of a shape: its relation\'s field for each')
end = s.index('/// A select of a shaped rule\'s value, subscribed on one stack')
s = s[:start] + open('scratch/oracle.rs').read() + '\n' + s[end:]

# Module doc.
rep('''//! hand where the fixture is small, the one a subscription opened then
//! folds its first frame to, the one the select answers, and the one an
//! oracle puts together from the answers of plain rules, one per part of
//! the shape, with no level, mount or host of the fold in it (`Oracle`).''',
'''//! hand where the fixture is small, the one a subscription opened then
//! folds its first frame to, the one the select answers, and the one an
//! oracle puts together from the answers of plain rules, one per part of
//! the shape, each over premises, an identity and an order the test
//! writes by hand (`Level`), with no level, mount or host of the fold in
//! it and nothing of how the shape reads its premises (`Oracle`).''')

# conforms takes levels.
rep('''async fn conforms(
    notebook: &str,
    relation: &str,
    subject: &str,
    steps: &[(&str, &str)],
) -> Result<()> {''', '''async fn conforms(
    notebook: &str,
    relation: &str,
    subject: &str,
    levels: &'static [Level],
    steps: &[(&str, &str)],
) -> Result<()> {''')
rep('''    let mut kept = Kept::open(stack, notebook, &select, &env).await?.drawn()?;''',
    '''    let mut kept = Kept::open(stack, notebook, &select, levels, &env)
        .await?
        .drawn()?;''')

# ITEMS.
rep('''/// No rows, one, several; a row changed, one removed, down to none.''',
'''/// [`ITEMS`] as the test means it: an item's row is told apart by the
/// item, whose title is one value of it.
const ITEM_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    rows("(?item :item/title ?title)", &["item"]),
];

/// No rows, one, several; a row changed, one removed, down to none.''')
rep('''    conforms(ITEMS, ":app/list", "app:main", &ITEM_STEPS).await''',
    '''    conforms(ITEMS, ":app/list", "app:main", ITEM_LEVELS, &ITEM_STEPS).await''')
rep('''/// The rows of a repeat with no `key:` are told apart, and ordered, by
/// every variable they range over, the item before its title: `item:a`'s
/// row, Milk, stands before `item:b`'s, Bread, though Bread sorts first,
/// on the page drawn from the edits as on the one drawn from nothing.
#[dialog_common::test]
async fn it_orders_rows_of_no_key_by_what_they_range_over() -> Result<()> {''',
'''/// The rows of a repeat no entry introduces are told apart, and ordered,
/// by their entity: `item:a`'s row, Milk, stands before `item:b`'s, Bread,
/// though Bread sorts first, on the page drawn from the edits as on the
/// one drawn from nothing.
#[dialog_common::test]
async fn it_orders_rows_no_entry_introduces_by_their_entity() -> Result<()> {''')
rep('''    let mut kept = Kept::open(stack, ITEMS, select, &env).await?.drawn()?;''',
    '''    let mut kept = Kept::open(stack, ITEMS, select, ITEM_LEVELS, &env)
        .await?
        .drawn()?;''')

# SIDE_BY_SIDE.
rep('''/// Two ordered repeats side by side in one element: a row the first
/// adds at its end stands before the first row the second shows, which
/// is not the first of its keys.
const SIDE_BY_SIDE: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:a/text text) :app.a/text)
(claim (:b/text text) :app.b/text)
(assert (app:main :app/name "main"))
(view (app:main :app/two {:html ?html})
  (app:main :app/name _)
  (?x :a/text ?a)
  (?y :b/text ?b)
  (?html = [:div (... [:p ?a]) (... [:i ?b])]))
"#;''',
'''/// Two ordered repeats side by side in one element, each the rows of a
/// keyed collection: a row the first adds at its end stands before the
/// first row the second shows, which is not the first of its entities.
const SIDE_BY_SIDE: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:app/as {text entity}) :app.app/as)
(claim (:app/bs {text entity}) :app.app/bs)
(claim (:a/text text) :app.a/text)
(claim (:b/text text) :app.b/text)
(assert (app:main :app/name "main"))
(view (app:main :app/two {:html ?html})
  (app:main :app/name _)
  (app:main :app/as {?ka ?x}) (?x :a/text ?a)
  (app:main :app/bs {?kb ?y}) (?y :b/text ?b)
  (?html = [:div (... [:p ?a]) (... [:i ?b])]))
"#;

/// [`SIDE_BY_SIDE`] as the test means it: each repeat's rows told apart
/// by their entity and in the order of their key.
const SIDE_BY_SIDE_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    ordered("(app:main :app/as {?ka ?x}) (?x :a/text ?a)", &["x"], &["ka"]),
    ordered("(app:main :app/bs {?kb ?y}) (?y :b/text ?b)", &["y"], &["kb"]),
];''')
rep('''/// The second repeat shown against the order of its keys, then rows of
/// the first added after it, and moved to its end.
const SIDE_BY_SIDE_STEPS: [(&str, &str); 4] = [
    (
        "the second repeat's rows, y:2 shown first",
        r#"(assert (y:1 :b/text "z")) (assert (y:2 :b/text "m"))"#,
    ),
    ("a row of the first", r#"(assert (x:1 :a/text "a"))"#),
    ("a row at the first's end", r#"(assert (x:2 :a/text "b"))"#),
    (
        "a row moved to the first's end",
        r#"(assert (x:1 :a/text "c"))"#,
    ),
];''',
'''/// The second repeat shown against the order of its entities, then rows
/// of the first added after it, and one moved to its end by its key.
const SIDE_BY_SIDE_STEPS: [(&str, &str); 4] = [
    (
        "the second repeat's rows, y:2 shown first",
        r#"(assert (y:1 :b/text "z")) (assert (app:main :app/bs {"z" y:1}))
           (assert (y:2 :b/text "m")) (assert (app:main :app/bs {"m" y:2}))"#,
    ),
    (
        "a row of the first",
        r#"(assert (x:1 :a/text "a")) (assert (app:main :app/as {"a" x:1}))"#,
    ),
    (
        "a row at the first's end",
        r#"(assert (x:2 :a/text "b")) (assert (app:main :app/as {"b" x:2}))"#,
    ),
    (
        "a row moved to the first's end",
        r#"(retract (app:main :app/as {"a" x:1})) (assert (app:main :app/as {"c" x:1}))"#,
    ),
];''')
rep('''    conforms(SIDE_BY_SIDE, ":app/two", "app:main", &SIDE_BY_SIDE_STEPS).await''',
    '''    conforms(
        SIDE_BY_SIDE,
        ":app/two",
        "app:main",
        SIDE_BY_SIDE_LEVELS,
        &SIDE_BY_SIDE_STEPS,
    )
    .await''')

# LAYERED.
rep('''/// The sidebar's rows are told apart by their layer and stand in the
/// order of its rank: a reorder moves a row, on the page as in the value.''',
'''/// The sidebar as the test means it: a layer's row is told apart by the
/// layer, and stands in the order of its key in the sidebar's keyed
/// collection.
const SIDEBAR_LEVELS: &[Level] = &[
    root("(cfg:sidebar :sidebar/top _)"),
    ordered(
        "(cfg:sidebar :sidebar/at {?key ?layer})
         (?layer :layer/label ?label :layer/rank ?rank
                 :layer/visibility {:visible ?visible} :layer/editing {:on ?editing})",
        &["layer"],
        &["key"],
    ),
];

/// The todos as the test means it: a todo's row is told apart by the
/// todo, whose title, status and label are each one value of it.
const LIST_LEVELS: &[Level] = &[
    root("(cfg:sidebar :sidebar/top _)"),
    rows(
        "(?todo :todo/visible-title {:layer ?layer :title ?title})
         (?todo :todo/status {:done ?done})
         (?done boolean/not ?undone)
         (?layer :layer/label ?label)",
        &["todo"],
    ),
];

/// The page as the test means it: the todos and the sidebar it calls.
const PAGE_LEVELS: &[Level] = &[
    root("(cfg:sidebar :sidebar/top _)"),
    rows(
        "(?todo :todo/visible-title {:layer ?layer :title ?title})
         (?todo :todo/status {:done ?done})
         (?done boolean/not ?undone)
         (?layer :layer/label ?label)",
        &["todo"],
    ),
    ordered(
        "(cfg:sidebar :sidebar/at {?key ?layer})
         (?layer :layer/label ?label :layer/rank ?rank
                 :layer/visibility {:visible ?visible} :layer/editing {:on ?editing})",
        &["layer"],
        &["key"],
    ),
];

/// The sidebar's rows are told apart by their layer and stand in the
/// order of its key: a reorder moves a row, on the page as in the value.''')
rep('''    conforms(LAYERED, ":todo/sidebar", "cfg:sidebar", &LAYERED_STEPS).await''',
    '''    conforms(
        LAYERED,
        ":todo/sidebar",
        "cfg:sidebar",
        SIDEBAR_LEVELS,
        &LAYERED_STEPS,
    )
    .await''')
rep('''    conforms(LAYERED, ":todo/list", "cfg:sidebar", &LAYERED_STEPS).await''',
    '''    conforms(LAYERED, ":todo/list", "cfg:sidebar", LIST_LEVELS, &LAYERED_STEPS).await''')
rep('''    conforms(LAYERED, ":todo/page", "cfg:sidebar", &LAYERED_STEPS).await''',
    '''    conforms(LAYERED, ":todo/page", "cfg:sidebar", PAGE_LEVELS, &LAYERED_STEPS).await''')

open(p, 'w').write(s)
