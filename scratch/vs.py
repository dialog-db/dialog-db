p = 'rust/dialog-notation/tests/view_shapes.rs'
s = open(p).read()
s = s.replace(""".target.value})}]]
                  key: ?item)]))""", """.target.value})}]])]))""")
s = s.replace("""(... [:li {:data-item ?item} ?title] key: ?item)]))""", """(... [:li {:data-item ?item} ?title])]))""")
s = s.replace("""    assert_eq!(subscription.shaped.parts[1].key, vec!["item".to_string()]);""",
"""    // An item's title is a claim of one value, so the item alone tells
    // its rows apart.
    assert_eq!(
        subscription.shaped.parts[1].identity,
        vec!["item".to_string()]
    );""")
s = s.replace("""/// A view with a repeat checks to a shape of two parts, the list and a
/// row per item under it,""", """/// A view with a repeat checks to a shape of two parts, the list and a
/// row per item under it, told apart by the item,""")
open(p, 'w').write(s)
