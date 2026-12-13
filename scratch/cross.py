p = "rust/dialog-notation/src/view/shape.rs"
s = open(p).read()

def rep(old, new, count=1):
    global s
    assert s.count(old) >= 1, old[:80]
    s = s.replace(old, new, count)

rep("""/// Give out `pool` among part `at` and the parts below it: each repeat
/// in its row takes the premises that name its own variables, the ones
/// no part above names, and every premise that names a variable one of
/// those binds; the rest are `at`'s own. `outside` is what the parts
/// above it name.""",
"""/// Give out `pool` among part `at` and the parts below it: each repeat
/// in its row takes the premises that name its own variables, the ones
/// no part above names, and every premise that names a variable one of
/// those binds; the rest are `at`'s own. `outside` is what the parts
/// above it name.
///
/// A premise two repeats beside each other both reach is read by each:
/// a rule's variables are one binding, so each repeat's rows are what
/// its premises give, joined with the other's where they name one
/// another's variables. `{:items (... ?it key: ?i) :tags (... ?gt key:
/// ?g)}` over `(?i :item/tag ?g)` holds each item that has a tag and
/// each tag that has an item.""")

rep("""    let mut taken: Vec<Option<usize>> = vec![None; pool.len()];""",
"""    let mut taken: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); pool.len()];""")
rep("""                if taken[index] == Some(*child) {
                    continue;
                }
                let read = names(premise);
                if !read.iter().any(|name| own.contains(name)) {
                    continue;
                }
                if taken[index].is_some() {
                    return Err(ShapeError::Crossed {
                        premise: premise.to_string(),
                    });
                }
                taken[index] = Some(*child);""",
"""                if taken[index].contains(child) {
                    continue;
                }
                let read = names(premise);
                if !read.iter().any(|name| own.contains(name)) {
                    continue;
                }
                taken[index].insert(*child);""")
rep("""        if !taken.contains(&Some(*child)) {""",
"""        if !taken.iter().any(|takers| takers.contains(child)) {""")
rep("""    for (premise, taken) in pool.into_iter().zip(taken) {
        match taken {
            Some(child) => theirs.entry(child).or_default().push(premise),
            None => mine.push(premise),
        }
    }""",
"""    for (premise, takers) in pool.into_iter().zip(taken) {
        match takers.is_empty() {
            true => mine.push(premise),
            false => {
                for child in takers {
                    theirs.entry(child).or_default().push(premise.clone());
                }
            }
        }
    }""")
rep("""    /// A premise that two repeats beside each other read.
    #[error("{premise} reads the rows of two repeats beside each other")]
    Crossed {
        /// The premise.
        premise: String,
    },
""", "")
rep("""            | ShapeError::Crossed { .. }
""", "")
rep("""    #[test]
    fn it_refuses_a_premise_two_repeats_beside_each_other_read() {
        let refused = shaped(
            "{:items (... ?it key: ?i) :tags (... ?gt key: ?g)}",
            &[
                "(?b :board/name _)",
                "(?i :item/text ?it)",
                "(?g :tag/text ?gt)",
                "(?i :item/tag ?g)",
            ],
        )
        .unwrap_err();
        assert!(matches!(refused, ShapeError::Crossed { .. }), "{refused}");
    }""",
"""    #[test]
    fn it_gives_a_premise_two_repeats_beside_each_other_read_to_each() {
        let shaped = shaped(
            "{:items (... ?it key: ?i) :tags (... ?gt key: ?g)}",
            &[
                "(?b :board/name _)",
                "(?i :item/text ?it)",
                "(?g :tag/text ?gt)",
                "(?i :item/tag ?g)",
            ],
        )
        .unwrap();
        let read = |part: usize| -> Vec<String> {
            shaped.parts[part]
                .premises
                .iter()
                .map(ToString::to_string)
                .collect()
        };
        assert!(read(1).contains(&"(?i :item/tag ?g)".to_string()), "{:?}", read(1));
        assert!(read(2).contains(&"(?i :item/tag ?g)".to_string()), "{:?}", read(2));
        assert_eq!(shaped.parts[1].identity, ["i"]);
        assert_eq!(shaped.parts[2].identity, ["g"]);
    }""")
open(p, "w").write(s)
print("ok")
