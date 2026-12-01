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

/// A chain's levels and the queries of their rows that differ in number
/// are refused, never truncated.
#[dialog_common::test]
fn it_refuses_levels_and_queries_of_another_number() -> Result<()> {
    let plan = plan_of(&tree(2))?;
    let [line] = lines(&plan)?
        .try_into()
        .map_err(|lines| anyhow::anyhow!("{lines:?}"))?;
    let query = level_query(&plan, line.levels[0].layer, None)?;
    let refused = nest("tree/level-1", &line.levels, std::slice::from_ref(&query));
    assert!(
        matches!(
            &refused,
            Err(LowerError::Mismatched { view, levels: 2, queries: 1 }) if view == "tree/level-1"
        ),
        "{refused:?}"
    );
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

#[path = "support/session.rs"]
mod session;

const CORE: &str = include_str!("fixtures/core.clj");
const NOTEBOOK: &str = include_str!("fixtures/notebook.clj");
const NOTEBOOK_VIEWS: &str = include_str!("fixtures/notebook-views.clj");
const TABLE: &str = include_str!("fixtures/table.clj");
const TABLE_VIEWS: &str = include_str!("fixtures/table-views.clj");

/// A document's forms, its writes left out.
fn defined(text: &str) -> Result<String> {
    Ok(dialog_notation::read(text)?
        .iter()
        .filter(|form| !matches!(form.head(), Some("assert" | "retract")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n"))
}

/// A document's concepts alone.
fn concepts(text: &str) -> Result<String> {
    Ok(dialog_notation::read(text)?
        .iter()
        .filter(|form| form.head() == Some("concept"))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n"))
}

async fn write(notebook: &mut session::Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// The rows of a layer as a set: each its columns' values, printed as
/// the notation writes them. A layer's own query reports its row as one
/// record, and a record holds a number as a map's value, the natural
/// `10` for a stored integer 10; a level reads the integer as stored.
/// The notation writes both `10`.
type Read = std::collections::BTreeSet<Vec<(String, String)>>;

fn printed(value: Option<&dialog_corpus::Value>) -> String {
    value
        .map(|value| dialog_notation::Syntax::Constant(value.clone()).to_string())
        .unwrap_or_else(|| "absent".into())
}

/// The rows of `layer` of `plan`, for `entity`, read twice: through the
/// layer's own query, projected to its columns, and through
/// [`level_query`], each column under its name.
async fn read_twice(
    notebook: &session::Notebook,
    plan: &Plan,
    layer: usize,
    entity: Option<&dialog_corpus::Value>,
) -> Result<(Read, Read)> {
    use dialog_notation::store::Read as _;
    let names: Vec<String> = plan.layers[layer]
        .row
        .iter()
        .filter(|name| entity.is_none() || **name != plan.entity)
        .cloned()
        .collect();
    let query = plan.query(layer, entity)?;
    let own = notebook
        .branch
        .read(
            query.select.clone(),
            query.rule.as_slice(),
            &notebook.operator,
        )
        .await?;
    let mut by_layer = Read::new();
    for conclusion in &own.rows {
        let row = plan.row(layer, &query, conclusion, entity)?;
        by_layer.insert(
            names
                .iter()
                .map(|name| (name.clone(), printed(row.get(name))))
                .collect(),
        );
    }
    let level = notebook
        .branch
        .read(level_query(plan, layer, entity)?, &[], &notebook.operator)
        .await?;
    let mut by_level = Read::new();
    for row in &level.rows {
        by_level.insert(
            names
                .iter()
                .map(|name| (name.clone(), printed(row.get(&column(name)))))
                .collect(),
        );
    }
    Ok((by_layer, by_level))
}

/// Every layer of `plan` read both ways agrees, for no entity and for
/// each entity its root layer shows. How many layers held a row.
async fn agree(notebook: &session::Notebook, plan: &Plan, asked: &str) -> Result<usize> {
    let mut held = 0;
    let mut entities = vec![None];
    if !plan.entity.is_empty() && !plan.layers[0].conditions.is_empty() {
        let (root, _) = read_twice(notebook, plan, 0, None).await?;
        let query = plan.query(0, None)?;
        use dialog_notation::store::Read as _;
        let own = notebook
            .branch
            .read(
                query.select.clone(),
                query.rule.as_slice(),
                &notebook.operator,
            )
            .await?;
        for conclusion in own.rows.iter().take(2) {
            if let Some(value) = plan.row(0, &query, conclusion, None)?.get(&plan.entity) {
                entities.push(Some(value.clone()));
            }
        }
        anyhow::ensure!(root.len() >= entities.len() - 1);
    }
    for entity in &entities {
        for layer in 0..plan.layers.len() {
            if plan.layers[layer].conditions.is_empty() {
                continue;
            }
            let (by_layer, by_level) = read_twice(notebook, plan, layer, entity.as_ref()).await?;
            assert_eq!(
                by_layer, by_level,
                "{asked}, layer {layer}, entity {entity:?}: the level reads other rows"
            );
            held += usize::from(!by_layer.is_empty());
        }
    }
    Ok(held)
}

/// A family of views: the documents they are defined by, what is
/// installed on the branch, the views asked, and two sets of facts.
type Family<'a> = (Vec<&'a str>, String, Vec<&'a str>, [&'a str; 2]);

/// For the same facts, each level's query reads the rows its layer's own
/// query reads, projected to the layer's columns: every view of the
/// fixtures, the tonk port's included, each on two sets of facts. The
/// notation has no optional field yet (`fixtures/table-views.clj`, the
/// GAP at `data-style`), so no hole is ever absent from a row; the
/// second set adds and retracts rows instead.
#[dialog_common::test]
async fn it_reads_each_level_as_its_layer_reads_it() -> Result<()> {
    let notebook_defined = defined(NOTEBOOK)?;
    let table_defined = defined(TABLE)?;
    let paged = [PAGED, LISTS];
    let families: [Family; 3] = [
        (
            paged.to_vec(),
            format!("{PAGED}\n{LISTS}"),
            vec![
                "(select (list/page ?w is: ?p))",
                "(select (todo/row ?t is: ?p))",
                "(select (message/row ?m is: ?p))",
            ],
            [
                r#"(assert (todo todo:a title: "a"))
                   (assert (todo todo:b title: "b"))
                   (assert (message message:1 at: 10 body: "one"))
                   (assert (window window:1 list: list:todos from: "a" to: "z"))
                   (assert (window window:2 list: list:messages from: 0 to: 100))"#,
                r#"(assert (todo todo:c title: "c"))
                   (retract (todo todo:a title: "a"))
                   (assert (message message:2 at: 20 body: "two"))
                   (assert (window window:1 list: list:todos from: "b" to: "c"))"#,
            ],
        ),
        (
            vec![CORE, &notebook_defined, NOTEBOOK_VIEWS],
            format!("{CORE}\n{}", concepts(NOTEBOOK)?),
            vec![
                "(select (notebook/ui ?n is: ?ui))",
                "(select (notebook/directory is: ?d))",
                "(select (notebook/index-page ?site is: ?page))",
                "(select (notebook/page ?site is: ?page))",
            ],
            [
                r#"(assert (notebook/named notebook:1 title: "Plan"))
                   (assert (notebook/blocks notebook:1 key: "N5" block: block:b))
                   (assert (notebook/block block:b notebook: notebook:1 source: "Second"))
                   (assert (notebook/index-route site:1 repo: "home" branch: "main"))
                   (assert (notebook/route site:1 entity: notebook:1 repo: "home" branch: "main"))"#,
                r#"(assert (notebook/blocks notebook:1 key: "N1" block: block:a))
                   (assert (notebook/block block:a notebook: notebook:1 source: "First"))
                   (assert (notebook/named notebook:2 title: "Empty"))
                   (assert (notebook/route site:1 entity: notebook:2 repo: "home" branch: "main"))
                   (retract (notebook/block block:b notebook: notebook:1 source: "Second"))"#,
            ],
        ),
        (
            vec![CORE, &table_defined, TABLE_VIEWS],
            format!("{CORE}\n{}", concepts(TABLE)?),
            vec![
                "(select (table/ui ?t is: ?ui))",
                "(select (table/directory is: ?d))",
            ],
            [
                r#"(assert (table table:1 name: "Book"))
                   (assert (table/sheet sheet:1 table: table:1 name: "One" order: "a"))
                   (assert (table/cell cell:1 sheet: sheet:1 at: "A1" content: "3"))"#,
                r#"(assert (table/sheet sheet:2 table: table:1 name: "Two" order: "b"))
                   (assert (table/cell cell:2 sheet: sheet:2 at: "B2" content: "=A1*2"))
                   (assert (table/column column:1 sheet: sheet:1 at: "A" width: "80"))
                   (assert (table/row row:1 sheet: sheet:1 at: "1" height: "20"))
                   (retract (table/cell cell:1 sheet: sheet:1 at: "A1" content: "3"))"#,
            ],
        ),
    ];
    for (documents, installed, asks, sets) in families {
        let mut notebook = session::Notebook::open().await?;
        write(&mut notebook, &installed).await?;
        let mut held = 0;
        for facts in sets {
            write(&mut notebook, facts).await?;
            for asked in &asks {
                let plan = plan_of(&format!("{}\n{asked}", documents.join("\n")))?;
                let here = agree(&notebook, &plan, asked).await?;
                assert!(
                    here > 0,
                    "{asked}: no layer held a row, so nothing was compared"
                );
                held += here;
            }
        }
        assert!(held > 0, "{asks:?}: no layer held a row");
    }
    Ok(())
}
