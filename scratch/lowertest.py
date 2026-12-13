p = "rust/dialog-notation/tests/lower.rs"
s = open(p).read()
start = s.index("/// A line of [`DEPTH`] levels nests into the deepest fold `nest` builds.")
end = s.index('#[path = "support/session.rs"]')
s = s[:start] + '''/// A line nests to its own depth, whatever it is: there is no deepest
/// fold `nest` builds.
#[dialog_common::test]
fn it_nests_a_line_of_any_depth() -> Result<()> {
    for depth in [1, 2, 4, 7] {
        let plan = plan_of(&tree(depth))?;
        let [line] = lines(&plan)?
            .try_into()
            .map_err(|lines| anyhow::anyhow!("{lines:?}"))?;
        assert_eq!(line.levels.len(), depth);
        let queries = line
            .levels
            .iter()
            .map(|level| Ok(level_query(&plan, level.layer, None)?))
            .collect::<Result<Vec<_>>>()?;
        let nested = nest("tree/level-1", &line.levels, &queries)?;
        assert_eq!(nested.depth(), depth);
        assert_eq!(matches!(nested, Nested::One(_)), depth == 1);
    }
    Ok(())
}

''' + s[end:]
s = s.replace("""//! A view's chains lowered to the engine's nested folds: each chain a
//! line of levels, each level grouped by the keys of its place and every
//! place above, and a chain deeper than the cap refused by a typed error
//! naming the view and the cap.""", """//! A view's chains lowered to the engine's nested folds: each chain a
//! line of levels, to any depth, each level grouped by the keys of its
//! place and every place above.""")
s = s.replace("    DEPTH, LowerError, Nested, collected,", "    LowerError, Nested, collected,")
open(p, "w").write(s)
print("ok")
