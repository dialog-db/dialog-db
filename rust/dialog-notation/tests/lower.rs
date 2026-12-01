//! A view's chains lowered to the engine's nested folds: each chain a
//! line of levels, each level grouped by the keys of its place and every
//! place above, and a chain deeper than the cap refused by a typed error
//! naming the view and the cap.

use anyhow::Result;
use dialog_notation::view::lower::{
    DEPTH, LowerError, Nested, collected, column, grouped, level_query, lines, nest,
};
use dialog_notation::{Analyzer, Plan, Step, compile_with, parse};
use dialog_query::Application;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

/// Two places under one `li` each hold the author: two sibling repeats.
const APART: &str = r#"
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (todo/author ?t name: ?name)
      (xyz.todo/author of: ?t is: ?name as: :text cardinality: :many))
    (query (todo/apart ?t is: ?line)
      (todo ?t title: ?title)
      (todo/author ?t name: ?name)
      (view ?line [:li {:title ?title} [:b ?name] [:i ?name]]))"#;

/// A tree of nodes, each level of a view collecting the children of the
/// one above, `depth` levels deep, each shown by its own entity alone.
fn tree(depth: usize) -> String {
    let mut text = String::from(
        r#"(concept (node ?n parent: ?p)
             (xyz.node/parent of: ?n is: ?p as: :entity cardinality: :one))"#,
    );
    text.push_str(&format!(
        "\n(query (tree/level-{depth} ?n parent: ?p is: ?v)
           (node ?n parent: ?p)
           (view ?v [:li {{:data-id ?n}}]))"
    ));
    for level in (1..depth).rev() {
        let below = level + 1;
        text.push_str(&format!(
            "\n(query (tree/level-{level} ?n parent: ?p is: ?v)
               (node ?n parent: ?p)
               (tree/level-{below} _ parent: ?n is: (distinct ?rows))
               (view ?v [:li {{:data-id ?n}} [:ul ?rows]]))"
        ));
    }
    text.push_str("\n(select (tree/level-1 ?n parent: node:root is: ?v))");
    text
}

fn plan_of(text: &str) -> Result<Plan> {
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(text)?);
    let refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(tree, &dialog_html::policies())?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!("no query whose answer is markup"))
}

/// The paged list is one line of two levels: the `ol` of the window, and
/// its rows, each grouped by the keys above it and its own.
#[dialog_common::test]
fn it_lowers_the_paged_list_to_one_line_of_two_levels() -> Result<()> {
    let plan = plan_of(&format!("{PAGED}\n{LISTS}\n(select (list/page ?w is: ?p))"))?;
    let [line] = lines(&plan)?
        .try_into()
        .map_err(|lines| anyhow::anyhow!("{lines:?}"))?;
    let [root, row] = &line.levels[..] else {
        anyhow::bail!("{:?}", line.levels);
    };
    assert_eq!(
        grouped(&line.levels, 1),
        root.key
            .iter()
            .chain(&row.key)
            .map(|field| column(field))
            .collect::<Vec<_>>()
    );
    let reduce = dialog_notation::view::lower::reduce(&line.levels, 0);
    assert!(
        reduce
            .entries
            .iter()
            .any(|entry| entry.field == collected(0)),
        "the root collects its rows: {reduce:?}"
    );
    Ok(())
}

/// `[:li {:title ?title} [:b ?name] [:i ?name]]`: two lines, the `i`s'
/// sharing the `li` with the `b`s', each a fold of the `li` and its own
/// repeat. The shared `li` is folded once per line.
#[dialog_common::test]
fn it_lowers_two_sibling_repeats_to_two_lines_sharing_the_root() -> Result<()> {
    let plan = plan_of(&format!("{APART}\n(select (todo/apart ?t is: ?line))"))?;
    let [first, second] = &lines(&plan)?[..] else {
        anyhow::bail!("not two lines");
    };
    assert_eq!(first.levels.len(), 2);
    assert_eq!(second.levels.len(), 2);
    assert_eq!(first.levels[0], second.levels[0], "the li is shared");
    assert_ne!(first.levels[1].place, second.levels[1].place);
    Ok(())
}

/// A level's query binds each column of its layer under the column's
/// name: the `li`'s, the to-do and its title, and the `b`'s, the author
/// too, so the level above and below it agree on the key they share.
#[dialog_common::test]
fn it_binds_each_column_of_a_level_under_its_name() -> Result<()> {
    let plan = plan_of(&format!("{APART}\n(select (todo/apart ?t is: ?line))"))?;
    let [first, _] = &lines(&plan)?[..] else {
        anyhow::bail!("not two lines");
    };
    for level in &first.levels {
        let query = level_query(&plan, level.layer, None)?;
        let bound = query.binds().unwrap_or_default();
        for field in level
            .key
            .iter()
            .chain(level.holes.iter().map(|hole| &hole.field))
        {
            assert!(
                bound.iter().any(|name| name == &column(field)),
                "{field} is not bound: {bound:?}"
            );
        }
    }
    Ok(())
}

/// A line of [`DEPTH`] levels nests into the deepest fold `nest` builds.
#[dialog_common::test]
fn it_nests_a_line_as_deep_as_the_cap() -> Result<()> {
    let plan = plan_of(&tree(DEPTH))?;
    let [line] = lines(&plan)?
        .try_into()
        .map_err(|lines| anyhow::anyhow!("{lines:?}"))?;
    assert_eq!(line.levels.len(), DEPTH);
    let queries = line
        .levels
        .iter()
        .map(|level| Ok(level_query(&plan, level.layer, None)?))
        .collect::<Result<Vec<_>>>()?;
    assert!(matches!(
        nest("tree/level-1", &line.levels, &queries)?,
        Nested::Four(_)
    ));
    Ok(())
}

/// A line one level deeper than the cap is refused, naming the view, its
/// depth and the cap.
#[dialog_common::test]
fn it_refuses_a_line_deeper_than_the_cap() -> Result<()> {
    let plan = plan_of(&tree(DEPTH + 1))?;
    let [line] = lines(&plan)?
        .try_into()
        .map_err(|lines| anyhow::anyhow!("{lines:?}"))?;
    let queries = line
        .levels
        .iter()
        .map(|level| Ok(level_query(&plan, level.layer, None)?))
        .collect::<Result<Vec<_>>>()?;
    let refused = nest("tree/level-1", &line.levels, &queries);
    assert!(
        matches!(
            &refused,
            Err(LowerError::Deep { view, depth, cap })
                if view == "tree/level-1" && *depth == DEPTH + 1 && *cap == DEPTH
        ),
        "{refused:?}"
    );
    Ok(())
}
