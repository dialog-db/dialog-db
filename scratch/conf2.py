p = 'rust/dialog-notation/tests/conformance.rs'
s = open(p).read()

def rep(a, b, count=1):
    global s
    assert s.count(a) == count, (s.count(a), a)
    s = s.replace(a, b)

def section(start, end, new):
    global s
    i = s.index(start)
    j = s.index(end, i)
    s = s[:i] + new + s[j:]

# Kept::open takes levels.
rep('''    async fn open(stack: Stack, notebook: &str, select: &str, env: &'a E) -> Result<Self> {''',
    '''    async fn open(
        stack: Stack,
        notebook: &str,
        select: &str,
        levels: &'static [Level],
        env: &'a E,
    ) -> Result<Self> {''')
rep('''        let oracle = Oracle::of(&subscription)?;''', '''        let oracle = Oracle::of(&subscription, levels)?;''')
rep('''    /// `notebook` installed on `stack`, and `select`, a select of the
    /// value of one subject of its shaped rule, subscribed.''',
    '''    /// `notebook` installed on `stack`, and `select`, a select of the
    /// value of one subject of its shaped rule, subscribed, its value
    /// meant as `levels` say.''')

# BOARDS: items in a keyed collection of their card.
section('/// Boards hold lists, lists hold cards, and a card holds its checklist', '/// Each change to the boards, as `(label, notation, the value after)`:',
'''/// Boards hold lists, lists hold cards, and a card holds its checklist
/// items and, beside them, its tags: example (i) of the design note, a
/// value that is no markup, four levels deep, with two repeats side by
/// side under a card. A card keeps its items in a keyed collection, which
/// they stand in the order of; lists, cards and tags stand in the order
/// of their entities.
const BOARDS: &str = r#"
(claim (:board/name text) :app.board/name)
(claim (:list/board entity) :app.list/board)
(claim (:list/name text) :app.list/name)
(claim (:card/list entity) :app.card/list)
(claim (:card/title text) :app.card/title)
(claim (:card/items {text entity}) :app.card/items)
(claim (:item/text text) :app.item/text)
(claim (:item/done boolean) :app.item/done)
(claim (:tag/card entity) :app.tag/card)
(claim (:tag/text text) :app.tag/text)
(claim (:board/view any) :app.board/view)
(rule (?b :board/view {:name  ?bn
                           :lists (... {:name  ?ln
                                        :cards (... {:title ?ct
                                                     :items (... {:text ?it :done ?id})
                                                     :tags  (... {:tag ?gt})})})})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?c :card/items {?k ?i}) (?i :item/text ?it) (?i :item/done ?id)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
"#;

/// [`BOARDS`] of `b:1` as the test means it: each row told apart by its
/// entity, an item's in the order of its key.
const BOARD_LEVELS: &[Level] = &[
    root("(b:1 :board/name ?bn)"),
    rows("(?l :list/board b:1) (?l :list/name ?ln)", &["l"]),
    rows("(?c :card/list ?l) (?c :card/title ?ct)", &["c"]),
    ordered(
        "(?c :card/items {?k ?i}) (?i :item/text ?it) (?i :item/done ?id)",
        &["i"],
        &["k"],
    ),
    rows("(?g :tag/card ?c) (?g :tag/text ?gt)", &["g"]),
];

''')

old_steps_a = '''        r#"(assert (b:1 :board/name "Home"))
           (assert (l:todo :list/board b:1 :list/name "To do"))
           (assert (c:1 :card/list l:todo :card/title "Milk"))
           (assert (i:1 :item/card c:1 :item/text "2 L" :item/done false))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))"#,'''
rep(old_steps_a, '''        r#"(assert (b:1 :board/name "Home"))
           (assert (l:todo :list/board b:1 :list/name "To do"))
           (assert (c:1 :card/list l:todo :card/title "Milk"))
           (assert (c:1 :card/items {"b" i:1}))
           (assert (i:1 :item/text "2 L" :item/done false))
           (assert (g:1 :tag/card c:1 :tag/text "shop"))"#,''')
rep('''        r#"(assert (i:2 :item/card c:1 :item/text "eggs" :item/done false))"#,''',
    '''        r#"(assert (c:1 :card/items {"c" i:2}))
           (assert (i:2 :item/text "eggs" :item/done false))"#,''')
rep('''        ITEM_REORDERED,
        r#"(assert (i:1 :item/text "milk 2 L"))"#,''',
    '''        ITEM_REORDERED,
        r#"(retract (c:1 :card/items {"b" i:1}))
           (assert (c:1 :card/items {"d" i:1}))
           (assert (i:1 :item/text "milk 2 L"))"#,''')
rep('''        r#"(assert (i:1 :item/text "a milk"))
           (assert (i:2 :item/text "z eggs"))
           (assert (i:3 :item/card c:1 :item/text "m tea" :item/done false))"#,''',
    '''        r#"(retract (c:1 :card/items {"d" i:1}))
           (assert (c:1 :card/items {"a" i:1}))
           (retract (c:1 :card/items {"c" i:2}))
           (assert (c:1 :card/items {"z" i:2}))
           (assert (c:1 :card/items {"m" i:3}))
           (assert (i:1 :item/text "a milk"))
           (assert (i:2 :item/text "z eggs"))
           (assert (i:3 :item/text "m tea" :item/done false))"#,''')
rep('''/// The edits of each step of [`BOARD_STEPS`], in the change notation
/// (`Shaped::said`): a change touches the rows it changes and no other;
/// a reorder moves a row and sets what changed in it; a card that goes,
/// or moves, takes what is under it with it in one edit.''',
    '''/// The edits of each step of [`BOARD_STEPS`], in the change notation
/// (`Shaped::said`): a change touches the rows it changes and no other;
/// a new key moves a row, and sets what changed in it beside; a card
/// that goes, or moves, takes what is under it with it in one edit.''')
rep('''    let mut kept = Kept::open(stack, BOARDS, "(select (b:1 :board/view ?v))", &env).await?;''',
    '''    let mut kept = Kept::open(
        stack,
        BOARDS,
        "(select (b:1 :board/view ?v))",
        BOARD_LEVELS,
        &env,
    )
    .await?;''')
rep('''/// The step of [`BOARD_STEPS`] whose rename reorders an item.
const ITEM_REORDERED: &str = "an item renamed past another, which by: orders";''',
    '''/// The step of [`BOARD_STEPS`] that moves an item past another by its
/// key, and renames it.
const ITEM_REORDERED: &str = "an item given a key past another's, and renamed";''')

# DEEP.
rep('''/// The six levels built, changed at the deepest, and cut in the middle.''',
    '''/// [`DEEP`] of `n:r` as the test means it: each row told apart by its
/// entity.
const DEEP_LEVELS: &[Level] = &[
    root("(n:r :n/name ?rn)"),
    rows("(?a :n/parent n:r) (?a :n/name ?an)", &["a"]),
    rows("(?b :n/parent ?a) (?b :n/name ?bn)", &["b"]),
    rows("(?c :n/parent ?b) (?c :n/name ?cn)", &["c"]),
    rows("(?d :n/parent ?c) (?d :n/name ?dn)", &["d"]),
    rows("(?e :n/parent ?d) (?e :n/name ?en)", &["e"]),
];

/// The six levels built, changed at the deepest, and cut in the middle.''')
rep('''        "a sibling at the sixth level, before the other",
        r#"(assert (n:e2 :n/parent n:d :n/name "a e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "a e"} {:name "e"}]}]}]}]}]}"#,''',
    '''        "a sibling at the sixth level, after the other, whose entity is first",
        r#"(assert (n:e2 :n/parent n:d :n/name "a e"))"#,
        r#"{:name "r" :kids [{:name "a" :kids [{:name "b" :kids [{:name "c" :kids [{:name "d" :kids [{:name "e"} {:name "a e"}]}]}]}]}]}"#,''')
rep('''        "the deepest renamed past its sibling",''', '''        "the deepest renamed where it stands",''')
rep('''    keeps(DEEP, "(select (n:r :root/deep ?v))", &DEEP_STEPS).await''',
    '''    keeps(DEEP, "(select (n:r :root/deep ?v))", DEEP_LEVELS, &DEEP_STEPS).await''')

# CARRIED.
rep('''/// A card with items and tags moved to another list in the transaction
/// that renames one of its items past another: the card moves with what
/// is under it, and the item it carries stands where `by:` puts it now,
/// on a host that applied the edits as in a fresh subscription.''',
    '''/// A card with items and tags moved to another list in the transaction
/// that gives one of its items a key past another's: the card moves with
/// what is under it, and the item it carries stands where its key puts it
/// now, on a host that applied the edits as in a fresh subscription.''')
rep('''           (assert (i:1 :item/card c:1 :item/text "a 2 L" :item/done false))
           (assert (i:2 :item/card c:1 :item/text "m eggs" :item/done false))''',
    '''           (assert (c:1 :card/items {"a" i:1}))
           (assert (c:1 :card/items {"m" i:2}))
           (assert (i:1 :item/text "a 2 L" :item/done false))
           (assert (i:2 :item/text "m eggs" :item/done false))''')
rep('''        "the card moved and an item it holds renamed past the other",
        r#"(assert (c:1 :card/list l:done))
           (assert (i:1 :item/text "z 2 L"))"#,''',
    '''        "the card moved and an item it holds given a key past the other's",
        r#"(assert (c:1 :card/list l:done))
           (retract (c:1 :card/items {"a" i:1}))
           (assert (c:1 :card/items {"z" i:1}))
           (assert (i:1 :item/text "z 2 L"))"#,''')
rep('''    keeps(BOARDS, "(select (b:1 :board/view ?v))", &CARRIED_STEPS).await''',
    '''    keeps(
        BOARDS,
        "(select (b:1 :board/view ?v))",
        BOARD_LEVELS,
        &CARRIED_STEPS,
    )
    .await''')

# CALLED.
rep('''/// The page through its callee's answer and its absence: a part with no''',
    '''/// [`CALLED`]'s page of `b:1` as the test means it: the lists it calls
/// in, each told apart by its entity.
const CALLED_LEVELS: &[Level] = &[
    root("(b:1 :board/name ?bn) (b:1 :board/open true)"),
    rows("(?l :list/board b:1) (?l :list/name ?ln)", &["l"]),
];

/// The page through its callee's answer and its absence: a part with no''')
rep('''    let mut kept = Kept::open(stack, CALLED, "(select (b:1 :board/page ?v))", &env).await?;''',
    '''    let mut kept = Kept::open(
        stack,
        CALLED,
        "(select (b:1 :board/page ?v))",
        CALLED_LEVELS,
        &env,
    )
    .await?;''')

# UNKEYED -> RECORDS.
rep('''/// Example (i) with no `key:` and no `by:` anywhere: each repeat is
/// one row per entity it reads, found by what it shows, its rows told
/// apart, and ordered, by its own variables, what it shows first.''',
    '''/// Example (i) with each row a record alone: each repeat is one row per
/// entity it reads, found by what it shows, its rows told apart, and
/// ordered, by that entity.''')
s = s.replace('UNKEYED', 'RECORDS')
rep('''/// Each change to the unkeyed boards, and the value the rule means after:''',
    '''/// [`RECORDS`] of `b:1` as the test means it.
const RECORD_LEVELS: &[Level] = &[
    root("(b:1 :board/name ?bn)"),
    rows("(?l :list/board b:1) (?l :list/name ?ln)", &["l"]),
    rows("(?c :card/list ?l) (?c :card/title ?ct)", &["c"]),
    rows("(?i :item/card ?c) (?i :item/text ?it)", &["i"]),
    rows("(?g :tag/card ?c) (?g :tag/text ?gt)", &["g"]),
];

/// Each change to the boards of records, and the value the rule means after:''')
s = s.replace(''':tags [{:tag "cold"} {:tag "shop"}]''', ''':tags [{:tag "shop"} {:tag "cold"}]''')
rep('''        "a second list before the first",''', '''        "a second list, after the first",''')
s = s.replace('''            :lists [{:cards [] :name "Done"}
                    {:cards [{:items [{:text "2 L"} {:text "oat"}] :tags [{:tag "shop"} {:tag "cold"}] :title "Milk"}]
                     :name "To do"}]}"#,''', '''            :lists [{:cards [{:items [{:text "2 L"} {:text "oat"}] :tags [{:tag "shop"} {:tag "cold"}] :title "Milk"}]
                     :name "To do"}
                    {:cards [] :name "Done"}]}"#,''')
s = s.replace('''            :lists [{:cards [] :name "Done"}
                    {:cards [{:items [{:text "3 L"} {:text "oat"}] :tags [{:tag "shop"} {:tag "cold"}] :title "Milk"}]
                     :name "To do"}]}"#,''', '''            :lists [{:cards [{:items [{:text "3 L"} {:text "oat"}] :tags [{:tag "shop"} {:tag "cold"}] :title "Milk"}]
                     :name "To do"}
                    {:cards [] :name "Done"}]}"#,''')
s = s.replace('''            :lists [{:cards [] :name "Done"}
                    {:cards [{:items [{:text "3 L"} {:text "oat"}] :tags [{:tag "shop"}] :title "Milk"}]
                     :name "To do"}]}"#,''', '''            :lists [{:cards [{:items [{:text "3 L"} {:text "oat"}] :tags [{:tag "shop"}] :title "Milk"}]
                     :name "To do"}
                    {:cards [] :name "Done"}]}"#,''')
rep('''async fn it_keeps_a_structure_with_no_key_as_its_rule_means_it() -> Result<()> {
    keeps(RECORDS, "(select (b:1 :board/view ?v))", &RECORDS_STEPS).await''',
    '''async fn it_keeps_a_structure_of_records_as_its_rule_means_it() -> Result<()> {
    keeps(
        RECORDS,
        "(select (b:1 :board/view ?v))",
        RECORD_LEVELS,
        &RECORDS_STEPS,
    )
    .await''')

# OWNED.
rep('''/// Each change to the owned board, and the value the rule means after.''',
    '''/// [`OWNED`] of `b:1` as the test means it: the owner is the root's,
/// and the items are joined on it.
const OWNED_LEVELS: &[Level] = &[
    root("(b:1 :board/owner ?o) (?o :user/name ?n)"),
    rows("(?i :item/owner ?o) (?i :item/text ?it)", &["i"]),
];

/// Each change to the owned board, and the value the rule means after.''')
rep('''    let mut kept = Kept::open(stack, OWNED, "(select (b:1 :board/mine ?v))", &env).await?;''',
    '''    let mut kept = Kept::open(
        stack,
        OWNED,
        "(select (b:1 :board/mine ?v))",
        OWNED_LEVELS,
        &env,
    )
    .await?;''')

# keeps.
rep('''/// `notebook`'s `select` kept from no data over `steps`, each with the
/// value the rule means after it, written by hand.
async fn keeps(notebook: &str, select: &str, steps: &[(&str, &str, &str)]) -> Result<()> {''',
    '''/// `notebook`'s `select` kept from no data over `steps`, each with the
/// value the rule means after it, written by hand, and meant as `levels`
/// say.
async fn keeps(
    notebook: &str,
    select: &str,
    levels: &'static [Level],
    steps: &[(&str, &str, &str)],
) -> Result<()> {''')
rep('''    let mut kept = Kept::open(stack, notebook, select, &env).await?;''',
    '''    let mut kept = Kept::open(stack, notebook, select, levels, &env).await?;''')

# TIED -> KEYED.
i = s.index('/// Rows ordered by a `by:` that two of them share: the tie is broken by')
s = s[:i] + '''/// Rows of a keyed collection: they stand in the order of their keys,
/// and a key changed alone moves a row and changes nothing in it.
const KEYED: &str = r#"
(claim (:app/name text) :app.app/name)
(claim (:app/items {text entity}) :app.app/items)
(claim (:item/title text) :app.item/title)
(claim (:app/ranked any) :app.app/ranked)
(rule (?a :app/ranked {:items (... {:title ?t})})
  (?a :app/name _)
  (?a :app/items {?k ?i}) (?i :item/title ?t))
"#;

/// [`KEYED`] of `app:main` as the test means it.
const KEYED_LEVELS: &[Level] = &[
    root("(app:main :app/name _)"),
    ordered(
        "(app:main :app/items {?k ?i}) (?i :item/title ?t)",
        &["i"],
        &["k"],
    ),
];

/// Each change to the keyed rows, the value the rule means after it, and
/// its edits.
const KEYED_STEPS: [(&str, &str, &str, &[&str]); 5] = [
    (
        "two rows, the later entity at the earlier key",
        r#"(assert (app:main :app/name "main"))
           (assert (app:main :app/items {"m" i:1}))
           (assert (app:main :app/items {"c" i:2}))
           (assert (i:1 :item/title "a"))
           (assert (i:2 :item/title "b"))"#,
        r#"{:items [{:title "b"} {:title "a"}]}"#,
        &[
            r#"(add [:items (... i:2)] {:title "b"} :after nil)"#,
            r#"(add [:items (... i:1)] {:title "a"} :after i:2)"#,
        ],
    ),
    (
        "a row at a key before both",
        r#"(assert (app:main :app/items {"a" i:3})) (assert (i:3 :item/title "c"))"#,
        r#"{:items [{:title "c"} {:title "b"} {:title "a"}]}"#,
        &[r#"(add [:items (... i:3)] {:title "c"} :after nil)"#],
    ),
    (
        "a key changed alone: the row moves, and nothing in it is set",
        r#"(retract (app:main :app/items {"a" i:3})) (assert (app:main :app/items {"z" i:3}))"#,
        r#"{:items [{:title "b"} {:title "a"} {:title "c"}]}"#,
        &["(move [:items (... i:3)] :after i:1)"],
    ),
    (
        "a title changed alone: the row is set where it stands",
        r#"(assert (i:2 :item/title "z"))"#,
        r#"{:items [{:title "z"} {:title "a"} {:title "c"}]}"#,
        &[r#"(set [:items (... i:2) :title] "z")"#],
    ),
    (
        "a row's entry taken back: the row goes",
        r#"(retract (app:main :app/items {"m" i:1}))"#,
        r#"{:items [{:title "z"} {:title "c"}]}"#,
        &["(remove [:items (... i:1)])"],
    ),
];

#[dialog_common::test]
async fn it_moves_a_row_whose_key_changes_alone() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut kept = Kept::open(
        stack,
        KEYED,
        "(select (app:main :app/ranked ?v))",
        KEYED_LEVELS,
        &env,
    )
    .await?;
    kept.poll().await?;
    kept.agree("nothing yet", None).await?;
    for (step, text, expected, said) in KEYED_STEPS {
        let edits = kept.change(text).await?;
        kept.agree(step, Some(expected)).await?;
        let written: Vec<String> = edits
            .iter()
            .flat_map(|edit| kept.subscription.shaped.said(edit))
            .collect();
        assert_eq!(written, said, "{step}: the edits are {edits:?}");
    }
    Ok(())
}
'''
open(p, 'w').write(s)
