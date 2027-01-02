//! A view's chains lowered to the engine's nested folds: each chain a
//! line of levels, to any depth, each level grouped by the keys of its
//! place and every place above.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::view::lower::{
    LowerError, Nested, collected, column, grouped, level_query, nest,
};
use dialog_notation::view::shape::Shaped;
use dialog_notation::{Analyzer, Step};
use dialog_query::Application;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

/// Two places under one `li` each hold the author: two sibling repeats.
const APART: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/author :the xyz.todo/author :as text)
    (concept :todo/apart :the xyz.todo/apart :as {:html any})
    (view/html (?t :todo/apart ?line)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:li {:title ?title} ... (distinct [:b ?name]) ... (distinct [:i ?name])]))"#;

/// A tree of nodes, `depth` levels deep: a view of a node whose markup
/// repeats its children, each repeating theirs, each shown by its own
/// entity alone.
fn tree(depth: usize) -> String {
    let mut markup = format!("[:li {{:data-id ?n{depth}}}]");
    for level in (1..depth).rev() {
        markup = format!("[:li {{:data-id ?n{level}}} [:ul ... (distinct {markup})]]");
    }
    let mut text = String::from(
        r#"(concept :node/parent :the xyz.node/parent :as entity)
           (concept :tree/view :the xyz.tree/view :as {:html any})
           (view/html (?n1 :tree/view ?v)
             (?n1 :node/parent ?p)"#,
    );
    for level in 2..=depth {
        let above = level - 1;
        text.push_str(&format!("\n  (?n{level} :node/parent ?n{above})"));
    }
    text.push_str(&format!("\n  (?v = {markup}))"));
    text.push_str("\n(select (?n :tree/view {:html ?v}))");
    text
}

/// The shape of the view the select at the end of `text` asks.
fn shaped(text: &str) -> Result<Shaped> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
    let refused: Vec<String> = checked
        .refusals()
        .map(|diagnostic| diagnostic.message.clone())
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some(subscription.shaped.clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no select of a view"))
}

/// The paged list is one line of two levels: the `ol` of the window, and
/// its rows, each grouped by the keys above it and its own.
#[dialog_common::test]
fn it_lowers_the_paged_list_to_one_line_of_two_levels() -> Result<()> {
    let shaped = shaped(&format!(
        "{PAGED}\n{LISTS}\n(select (?w :list/page {{:html ?p}}))"
    ))?;
    let [line] = shaped
        .lines()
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
    let shaped = shaped(&format!(
        "{APART}\n(select (?t :todo/apart {{:html ?line}}))"
    ))?;
    let [first, second] = &shaped.lines()[..] else {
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
    let shaped = shaped(&format!(
        "{APART}\n(select (?t :todo/apart {{:html ?line}}))"
    ))?;
    let [first, _] = &shaped.lines()[..] else {
        anyhow::bail!("not two lines");
    };
    for level in &first.levels {
        let query = level_query(shaped.layered(), level.layer, None)?;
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

/// A chain's levels and the queries of their rows that differ in number
/// are refused, never truncated.
#[dialog_common::test]
fn it_refuses_levels_and_queries_of_another_number() -> Result<()> {
    let shaped = shaped(&tree(2))?;
    let [line] = shaped
        .lines()
        .try_into()
        .map_err(|lines| anyhow::anyhow!("{lines:?}"))?;
    let query = level_query(shaped.layered(), line.levels[0].layer, None)?;
    let refused = nest(&shaped.name, &line.levels, std::slice::from_ref(&query));
    assert!(
        matches!(
            &refused,
            Err(LowerError::Mismatched { view, levels: 2, queries: 1 }) if *view == shaped.name
        ),
        "{refused:?}"
    );
    Ok(())
}

/// A line nests to its own depth, whatever it is: there is no deepest
/// fold `nest` builds.
#[dialog_common::test]
fn it_nests_a_line_of_any_depth() -> Result<()> {
    for depth in [1, 2, 4, 7] {
        let shaped = shaped(&tree(depth))?;
        let [line] = shaped
            .lines()
            .try_into()
            .map_err(|lines| anyhow::anyhow!("{lines:?}"))?;
        assert_eq!(line.levels.len(), depth);
        let queries = line
            .levels
            .iter()
            .map(|level| Ok(level_query(shaped.layered(), level.layer, None)?))
            .collect::<Result<Vec<_>>>()?;
        let nested = nest(&shaped.name, &line.levels, &queries)?;
        assert_eq!(nested.depth(), depth);
        assert_eq!(matches!(nested, Nested::One(_)), depth == 1);
    }
    Ok(())
}
