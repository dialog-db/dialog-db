//! Each level of each fixture view holds what its layer derives: the
//! layer's own query, a rule over its conditions read through the rule
//! ([`Layered::query`](dialog_notation::view::shape::Shaped::layered)),
//! answers every column and the entity of every row the level's
//! premises answer asked with no rule
//! ([`dialog_notation::view::lower::keyed_level_query`]), and the rows
//! the view's subscription holds at that level, each key and each hole,
//! are those rows grouped by the keys of the level and every level
//! above it. The fold is checked against a derivation that is not a
//! fold, and the premises against the rule they were compiled from.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::store::Read;
use dialog_notation::view::lower::{Level, column, keyed_level_query};
use dialog_notation::view::mount::{Broadcast, LevelRow, RowKey};
use dialog_notation::{Analyzer, Step, Syntax};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CORE: &str = include_str!("fixtures/core.clj");
const NOTEBOOK: &str = include_str!("fixtures/notebook.clj");
const NOTEBOOK_VIEWS: &str = include_str!("fixtures/notebook-views.clj");
const TABLE: &str = include_str!("fixtures/table.clj");
const TABLE_VIEWS: &str = include_str!("fixtures/table-views.clj");
const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

/// A notebook with blocks, a site on its index route and one on its
/// page, beside the scratch notebook the sketch seeds.
const NOTEBOOK_ROWS: &str = r#"
    (assert (notebook:1 :notebook/title "Plan"))
    (assert (notebook:1 :notebook/at* {"N5" block:b}))
    (assert (notebook:1 :notebook/at* {"N1" block:a}))
    (assert (block:b :block/notebook notebook:1 :block/source "Second"))
    (assert (block:a :block/notebook notebook:1 :block/source "First"))
    (assert (site:1 :site/repo "home" :site/branch "main"))
    (assert (site:2 :site/entity notebook:1 :site/repo "home" :site/branch "main"))"#;

/// What changes after [`NOTEBOOK_ROWS`]: a block added at a key between
/// two, another notebook with no block, and a block retracted.
const NOTEBOOK_CHANGES: &str = r#"
    (assert (notebook:1 :notebook/at* {"N3" block:c}))
    (assert (block:c :block/notebook notebook:1 :block/source "Third"))
    (assert (notebook:2 :notebook/title "Empty"))
    (retract (block:b :block/notebook notebook:1 :block/source "Second"))"#;

/// Two lists of members, each paged by a window that compares the
/// members' keys, through a rule that derives the lists.
const PAGED_ROWS: &str = r#"
    (assert (todo:a :todo/title "a"))
    (assert (todo:b :todo/title "b"))
    (assert (todo:c :todo/title "c"))
    (assert (message:1 :message/at "0010" :message/body "one"))
    (assert (message:2 :message/at "0020" :message/body "two"))
    (assert (window:1 :window/list list:todos :window/from "b" :window/to "d"))
    (assert (window:2 :window/list list:messages :window/from "0015" :window/to "0100"))"#;

/// What changes after [`PAGED_ROWS`]: a member added in the window and
/// one outside it, one retracted, and a window moved.
const PAGED_CHANGES: &str = r#"
    (assert (todo:bb :todo/title "bb"))
    (assert (todo:z :todo/title "z"))
    (retract (todo:b :todo/title "b"))
    (assert (message:3 :message/at "0030" :message/body "three"))
    (retract (window:1 :window/from "b"))
    (assert (window:1 :window/from "a"))"#;

/// A workbook with a sheet and a cell, beside the sketch's seeds.
const TABLE_ROWS: &str = r#"
    (assert (table:1 :table/name "Book"))
    (assert (sheet:1 :sheet/table table:1 :sheet/name "One" :sheet/order "a"))
    (assert (cell:1 :cell/sheet sheet:1 :cell/at "A1" :cell/content "3"))"#;

/// What changes after [`TABLE_ROWS`]: a sheet, a cell, a column and a
/// row added, and the first cell retracted.
const TABLE_CHANGES: &str = r#"
    (assert (sheet:2 :sheet/table table:1 :sheet/name "Two" :sheet/order "b"))
    (assert (cell:2 :cell/sheet sheet:2 :cell/at "B2" :cell/content "=A1*2"))
    (assert (column:1 :column/sheet sheet:1 :column/at "A" :column/width "80"))
    (assert (row:1 :row/sheet sheet:1 :row/at "1" :row/height "20"))
    (retract (cell:1 :cell/sheet sheet:1 :cell/at "A1" :cell/content "3"))"#;

/// The relation of each `(view/html …)` of `text`: `:notebook/ui` of `(view
/// (?n :notebook/ui {:html ?ui}) …)`.
fn relations(text: &str) -> Result<Vec<String>> {
    Ok(dialog_notation::parse(text)?
        .iter()
        .filter(|form| form.applies() == Some("view/html"))
        .filter_map(|form| {
            let head = form.operand()?.items.first()?;
            let relation = head.operand()?.items.first()?;
            Some(relation.to_string())
        })
        .collect())
}

/// A value as the notation writes it: a number is one whatever numeric
/// type holds it, as a key is ([`RowKey`]).
fn printed(value: Option<&Value>) -> String {
    value
        .map(|value| Syntax::Constant(value.clone()).to_string())
        .unwrap_or_else(|| "absent".into())
}

/// A row of a level: the key values of it and every row above it, and
/// its holes, each by its field.
type Kept = (BTreeMap<String, String>, BTreeMap<String, String>);

/// The rows a snapshot holds at `depth`, under `above`, each with the
/// key values of the rows above it and its holes.
fn held(
    rows: &[LevelRow],
    depth: usize,
    above: &mut BTreeMap<String, String>,
    into: &mut BTreeSet<Kept>,
) {
    for row in rows {
        let outer = above.clone();
        for (field, value) in row.key.values() {
            above.insert(field.clone(), printed(value.as_ref()));
        }
        match depth {
            0 => {
                let holes = row
                    .holes
                    .iter()
                    .map(|(field, value)| (field.clone(), printed(value.as_ref())))
                    .collect();
                into.insert((above.clone(), holes));
            }
            _ => held(&row.children, depth - 1, above, into),
        }
        *above = outer;
    }
}

/// The one value a level shows of a hole's `values`: of several, the
/// least where the rows are ordered by the hole, as a member under two
/// keys of a collection stands at its least key, and otherwise the
/// engine's election at equal standing, the greatest tie-break.
fn shown(hole: &str, values: &[Option<Value>], ordered: bool) -> String {
    let present: Vec<Value> = values.iter().flatten().cloned().collect();
    let one = match ordered {
        true => present
            .into_iter()
            .min_by_key(|value| RowKey::new([(hole, Some(value.clone()))])),
        false => present.into_iter().max_by_key(Value::tiebreak),
    };
    printed(one.as_ref())
}

/// The distinct values each hole of a group of rows holds.
type Gathered = BTreeMap<String, Vec<Option<Value>>>;

/// What the level at `depth` of `levels` holds, derived from the rows
/// of its layer, `rows`: grouped by the keys of the level and every
/// level above it, each hole the one value [`shown`] of what the group
/// holds. A level the chain shares with its parent shows no hole of its
/// own.
fn derived(
    rows: &[BTreeMap<String, Value>],
    levels: &[Level],
    depth: usize,
    shared: usize,
    order: &[String],
) -> BTreeSet<Kept> {
    let keys: Vec<&String> = levels[..=depth]
        .iter()
        .flat_map(|level| &level.key)
        .collect();
    let mut groups: BTreeMap<BTreeMap<String, String>, Gathered> = BTreeMap::new();
    for row in rows {
        let key = keys
            .iter()
            .map(|field| ((*field).clone(), printed(row.get(*field))))
            .collect();
        let holes = groups.entry(key).or_default();
        if depth >= shared {
            for hole in &levels[depth].holes {
                let values = holes.entry(hole.field.clone()).or_default();
                let value = row.get(&hole.field).cloned();
                if !values.contains(&value) {
                    values.push(value);
                }
            }
        }
    }
    groups
        .into_iter()
        .map(|(key, holes)| {
            let holes = holes
                .into_iter()
                .map(|(field, values)| {
                    let ordered = order.contains(&field);
                    let value = shown(&field, &values, ordered);
                    (field, value)
                })
                .collect();
            (key, holes)
        })
        .collect()
}

/// A row of a layer said as its entity and every column, each as the
/// notation writes it.
type Said = BTreeSet<Vec<(String, String)>>;

fn said(entity: Option<&Value>, row: &BTreeMap<String, Value>) -> Vec<(String, String)> {
    std::iter::once(("[entity]".to_string(), printed(entity)))
        .chain(
            row.iter()
                .map(|(name, value)| (name.clone(), printed(Some(value)))),
        )
        .collect()
}

/// For each view of the notebook's, the table's and the paged lists',
/// every level of each of its chains, over two sets of facts, the second
/// adding and retracting rows: the level's layer, read through its own
/// rule, answers the entity and every column of each row its premises
/// answer asked with no rule; and the rows the view's subscription holds
/// at that level, every key and every hole, are those rows grouped by
/// the level's keys. (At d778d09bb a query answered through its rule
/// was compared with its premises asked alone, and each level's query
/// with its layer's own; a view has no rule of its own to answer it
/// now, so the layer's rule stands for it, and the subscription is
/// compared with both.)
#[dialog_common::test]
async fn it_answers_each_fixture_query_through_its_premises() -> Result<()> {
    let mut compared = 0;
    let mut rows = 0;
    let mut holes = 0;
    for (definitions, views, sets) in [
        (
            format!("{CORE}\n{NOTEBOOK}"),
            NOTEBOOK_VIEWS,
            [NOTEBOOK_ROWS, NOTEBOOK_CHANGES],
        ),
        (
            format!("{CORE}\n{TABLE}"),
            TABLE_VIEWS,
            [TABLE_ROWS, TABLE_CHANGES],
        ),
        (PAGED.to_string(), LISTS, [PAGED_ROWS, PAGED_CHANGES]),
    ] {
        let mut notebook = Notebook::open().await?;
        let (_, diagnostics) = notebook.submit(&format!("{definitions}\n{views}")).await?;
        anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
        for writes in sets {
            let (_, diagnostics) = notebook.submit(writes).await?;
            anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
            let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
            let checked = check(&analyzer, &format!("{definitions}\n{views}"));
            analyzer.applied(&checked);
            anyhow::ensure!(
                checked.refusals().next().is_none(),
                "{:?}",
                checked.diagnostics()
            );
            let mut relations = relations(views)?;
            if views == LISTS {
                relations.extend(self::relations(PAGED)?);
            }
            for relation in relations {
                let select = format!("(select (?subject {relation} {{:html ?html}}))");
                let checked = check(&analyzer, &select);
                analyzer.applied(&checked);
                let subscription = checked
                    .steps()
                    .iter()
                    .find_map(|step| match step {
                        Step::Subscribed(subscription) => Some((**subscription).clone()),
                        _ => None,
                    })
                    .ok_or_else(|| anyhow::anyhow!("{select}: {:?}", checked.diagnostics()))?;
                let (_, frame) = Live::new(notebook.branch.clone())
                    .once(&subscription, &dialog_html::policies(), &notebook.operator)
                    .await?;
                let layered = subscription.shaped.layered();
                for (line, broadcast) in subscription.shaped.lines().iter().zip(&frame) {
                    let Broadcast::Snapshot(snapshot) = broadcast else {
                        anyhow::bail!("{select}: a first frame of snapshots: {frame:?}");
                    };
                    for depth in 0..line.levels.len() {
                        // A root that stands once, of a constant subject, is
                        // told apart by nothing and read by no premise.
                        if line.levels[..=depth]
                            .iter()
                            .all(|level| level.key.is_empty())
                        {
                            continue;
                        }
                        let at = format!("{select}, chain {}, level {depth}", line.chain.id);
                        let layer = line.levels[depth].layer;
                        let keyed: BTreeSet<String> = line.levels[..=depth]
                            .iter()
                            .flat_map(|level| level.key.iter().cloned())
                            .collect();

                        // The layer through its own rule.
                        let query = layered.query(layer, None, &keyed)?;
                        let mut by_rule = Said::new();
                        let mut derivation = Vec::new();
                        for conclusion in &notebook
                            .branch
                            .read(
                                query.select.clone(),
                                query.rule.as_slice(),
                                &notebook.operator,
                            )
                            .await?
                            .rows
                        {
                            let (entity, row) = layered.row(layer, &query, conclusion, None)?;
                            by_rule.insert(said(entity.as_ref(), &row));
                            derivation.push(row);
                        }

                        // The level's premises, asked with no rule.
                        let names = &layered.layers[layer].row;
                        let by_premises: Said = notebook
                            .branch
                            .read(
                                keyed_level_query(layered, &line.levels, depth, None)?,
                                &[],
                                &notebook.operator,
                            )
                            .await?
                            .rows
                            .iter()
                            .map(|found| {
                                let entity =
                                    found.entity().map(|entity| Value::Entity(entity.clone()));
                                let row = names
                                    .iter()
                                    .filter_map(|name| {
                                        Some((name.clone(), found.get(&column(name))?.clone()))
                                    })
                                    .collect();
                                said(entity.as_ref(), &row)
                            })
                            .collect();
                        assert_eq!(by_rule, by_premises, "{at}: the premises answer other rows");

                        // The subscription's rows, keys and holes.
                        let mut kept = BTreeSet::new();
                        held(&snapshot.rows, depth, &mut BTreeMap::new(), &mut kept);
                        let order = line.chain.order.get(depth).cloned().unwrap_or_default();
                        let expected =
                            derived(&derivation, &line.levels, depth, line.chain.shared, &order);
                        assert_eq!(kept, expected, "{at}: the level holds other rows");
                        rows += kept.len();
                        holes += kept.iter().map(|(_, holes)| holes.len()).sum::<usize>();
                        compared += 1;
                    }
                }
            }
        }
    }
    assert!(compared >= 10, "{compared} levels compared");
    assert!(rows > 0, "the fixtures answer rows");
    assert!(holes > 0, "the fixtures' rows hold holes");
    Ok(())
}
