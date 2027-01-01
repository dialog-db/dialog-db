//! A rule and a select read a branch's search tree as the engine's
//! resolvers answer it: `tree-node`, `tree-span`, `tree-entry`,
//! `tree-block` and `tree-value` of a node a premise names, and `key-part`
//! and `separator-part` of the keys they give (#2106).

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash;
use dialog_corpus::Entity;
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error, Step};
use std::collections::BTreeSet;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "
    (concept :look/open :the xyz.look/open :as entity)
    (concept :node/kind :the xyz.node/kind :as text)
    (concept :node/count :the xyz.node/count :as natural)
    (concept :node/child :the xyz.node/child :as entity)
    (concept :node/below :the xyz.node/below :as entity)
    (concept :entry/state :the xyz.entry/state :as text)
    (concept :entry/part :the xyz.entry/part :as text)
    (concept :span/part :the xyz.span/part :as text)
    (concept :fill/v :the xyz.fill/v :as text)";

/// The rules a tree is looked at through, each of the nodes open.
const RULES: &str = "
    (rule (deduce (?n :node/kind ?kind)) (_ :look/open* ?n) (?n tree-node {:kind ?kind}))
    (rule (deduce (?n :node/count ?count)) (_ :look/open* ?n) ({:of ?n} tree-node {:count ?count}))
    (rule (deduce (?n :node/child* ?child)) (_ :look/open* ?n) (?n tree-span {:node ?child}))
    (rule (deduce (?e :entry/state ?state)) (_ :look/open* ?n) (?n tree-entry {:entry ?e :state ?state}))
    (rule (deduce (?e :entry/part* ?text))
      (_ :look/open* ?n) (?n tree-entry {:entry ?e :key ?key})
      (?key key-part {:kind \"attribute\" :text ?text}))
    (rule (deduce (?s :span/part* ?kind))
      (_ :look/open* ?n) (?n tree-span {:span ?s :separator ?from})
      (?from separator-part {:kind ?kind}))";

/// A notebook of a tree with more than one node ([`grow`]), and the entity of
/// its root.
async fn grown() -> Result<(Notebook, Entity)> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let root = grow(&mut notebook).await?;
    Ok((notebook, root))
}

/// Writes facts until the root of the branch's tree is an index, and gives the
/// root. Each is long enough that a few hundred make a tree of two levels or
/// more, but how many it takes differs from run to run: a notebook signs with
/// a key of its own.
async fn grow(notebook: &mut Notebook) -> Result<Entity> {
    let pad = "p".repeat(160);
    for from in (0..6_000).step_by(600) {
        let facts: Vec<String> = (from..from + 600)
            .map(|at| format!("(assert (fill:{at} :fill/v \"{at}-{pad}\"))"))
            .collect();
        notebook.submit(&facts.join("\n")).await?;
        let root = root(notebook)?;
        let index =
            format!("(select [?v] (fill:0 :fill/v ?v) ({root} tree-node {{:kind \"index\"}}))");
        if !rows(notebook, &index).await?.is_empty() {
            return Ok(root);
        }
    }
    anyhow::bail!("6000 facts in one node")
}

/// The branch's root node as it stands.
fn root(notebook: &Notebook) -> Result<Entity> {
    let revision = notebook.branch.revision().context("a revision")?;
    Ok(Entity::from_node(revision.tree.hash())?)
}

/// The rows `select` answers.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// What each row ends in.
fn values(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| row.trim_end_matches([')', ']', '}']).rsplit(' ').next())
        .map(ToString::to_string)
        .collect()
}

/// Opens every node below `root`, which is open, and gives them all. How many
/// levels a tree has and which entries a node of it holds differs from run to
/// run ([`grow`]), so no one node is sure to be a segment, or to hold an
/// attribute's key.
async fn open_below(notebook: &mut Notebook, root: &Entity) -> Result<BTreeSet<String>> {
    notebook
        .submit(
            "(rule (deduce (?n :node/below* ?child))
               (_ :look/open* ?n) (?n tree-span {:node ?child}))",
        )
        .await?;
    let mut open = BTreeSet::from([root.to_string()]);
    loop {
        let children = values(&rows(notebook, "(select (?n :node/below* ?c))").await?);
        let below: Vec<String> = children.difference(&open).cloned().collect();
        if below.is_empty() {
            return Ok(open);
        }
        let looks: Vec<String> = below
            .iter()
            .map(|node| format!("(assert (look:1 :look/open* {node}))"))
            .collect();
        notebook.submit(&looks.join("\n")).await?;
        open.extend(below);
    }
}

/// The refusals of `text`, after [`CLAIMS`].
fn refused(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect())
}

/// Rules read a node open, its children, its entries and the parts of
/// their keys; a node opened later is read then, and one closed no more.
#[dialog_common::test]
async fn it_reads_the_nodes_a_rule_is_given() -> Result<()> {
    let (mut notebook, root) = grown().await?;
    notebook.submit(RULES).await?;
    assert!(
        rows(&mut notebook, "(select (?n :node/kind ?k))")
            .await?
            .is_empty()
    );

    notebook
        .submit(&format!("(assert (look:1 :look/open* {root}))"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?n :node/kind ?k))").await?,
        [format!("({root} :node/kind \"index\")")]
    );
    let children = rows(&mut notebook, "(select (?n :node/child* ?c))").await?;
    let count = rows(&mut notebook, "(select (?n :node/count ?c))").await?;
    assert_eq!(count, [format!("({root} :node/count {})", children.len())]);
    assert!(children.len() > 1, "{children:?}");
    let parts = rows(&mut notebook, "(select (?s :span/part* ?p))").await?;
    assert!(values(&parts).contains("\"min\""), "{parts:?}");

    let open = open_below(&mut notebook, &root).await?;
    let kinds = rows(&mut notebook, "(select (?n :node/kind ?k))").await?;
    assert_eq!(kinds.len(), open.len());
    assert_eq!(
        values(&kinds),
        BTreeSet::from(["\"index\"".into(), "\"segment\"".into()])
    );
    let entries = rows(&mut notebook, "(select (?e :entry/state ?s))").await?;
    assert!(!entries.is_empty());
    assert_eq!(values(&entries), BTreeSet::from(["\"asserted\"".into()]));
    let named = rows(&mut notebook, "(select (?e :entry/part* ?t))").await?;
    assert!(!named.is_empty());

    for open in open {
        notebook
            .submit(&format!("(retract (look:1 :look/open* {open}))"))
            .await?;
    }
    for select in [
        "(select (?n :node/kind ?k))",
        "(select (?e :entry/state ?s))",
    ] {
        assert!(rows(&mut notebook, select).await?.is_empty(), "{select}");
    }
    Ok(())
}

/// A select reads a node as a rule does, one written in it or one a premise
/// gives, and a cell given a value keeps the rows that hold it.
#[dialog_common::test]
async fn it_reads_a_node_in_a_select() -> Result<()> {
    let (mut notebook, root) = grown().await?;
    notebook
        .submit(&format!("(assert (look:1 :look/open* {root}))"))
        .await?;
    let read = rows(
        &mut notebook,
        "(select {:l ?l :n ?n} (?l :look/open* ?n) (?n tree-node {:kind \"index\" :count ?c}))",
    )
    .await?;
    assert!(!read.is_empty());
    // A number written is the cell's own type of number.
    for (at, found) in [("0", 1), ("0.0", 1), ("100000", 0)] {
        let written = format!("(?n tree-span {{:at {at} :node ?c}})");
        let tied = format!("(?n tree-span {{:at ?at :node ?c}}) (?at = {at})");
        for read in [written, tied] {
            let select = format!("(select [?l ?n] (?l :look/open* ?n) {read})");
            let answered = rows(&mut notebook, &select).await?;
            assert_eq!(answered.len(), found, "{select}");
        }
    }
    let none = rows(
        &mut notebook,
        "(select {:l ?l :n ?n} (?l :look/open* ?n) (?n tree-node {:kind \"segment\"}))",
    )
    .await?;
    assert_eq!(none, Vec::<String>::new());
    Ok(())
}

/// A standing read follows the nodes open.
#[dialog_common::test]
async fn it_keeps_a_read_of_the_open_nodes_current() -> Result<()> {
    let (mut notebook, root) = grown().await?;
    notebook.submit(RULES).await?;
    let (_query, _standing, mut live) = notebook.counted("(select (?n :node/kind ?k))")?;
    let mut held = 0;
    for (write, expected) in [
        (None, 0),
        (Some(format!("(assert (look:1 :look/open* {root}))")), 1),
        (Some("(assert (fill:1 :fill/v \"other\"))".into()), 1),
        (Some(format!("(retract (look:1 :look/open* {root}))")), 0),
    ] {
        if let Some(write) = &write {
            notebook.submit(write).await?;
        }
        if let Some(delta) = live.poll(&notebook.operator).await? {
            held = held + delta.asserted.len() - delta.retracted.len();
        }
        assert_eq!(held, expected, "after {write:?}");
    }
    Ok(())
}

/// The premises of a rule in any order are one rule, and answer alike.
#[dialog_common::test]
async fn it_reads_the_same_whatever_order_the_premises_are_in() -> Result<()> {
    let premises = [
        "(_ :look/open* ?n)",
        "(?n tree-entry {:entry ?e :key ?key})",
        "(?key key-part {:kind \"attribute\" :text ?text})",
    ];
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit("(assert (fill:0 :fill/v \"0\"))").await?;
    let root = root(&notebook)?;
    notebook
        .submit(&format!("(assert (look:1 :look/open* {root}))"))
        .await?;
    open_below(&mut notebook, &root).await?;
    let (mut stored, mut answered) = (BTreeSet::new(), BTreeSet::new());
    for order in orders(&premises) {
        let rule = format!(
            "(rule (deduce (?e :entry/part* ?text)) {})",
            order.join(" ")
        );
        let mut analyzer = Analyzer::new()?;
        let claims = check(&analyzer, CLAIMS);
        analyzer.applied(&claims);
        let checked = check(&analyzer, &rule);
        assert_eq!(checked.refusals().count(), 0, "{rule}");
        let [Step::Deduce(deduced)] = checked.steps() else {
            anyhow::bail!("{rule}: {:?}", checked.steps());
        };
        stored.insert(deduced.this().to_string());
        notebook.submit(&rule).await?;
        answered.insert(rows(&mut notebook, "(select (?e :entry/part* ?t))").await?);
    }
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert_eq!(answered.len(), 1, "{answered:?}");
    assert!(answered.iter().all(|rows| !rows.is_empty()));
    Ok(())
}

/// A node no premise names is refused at the check: a tree is not listed.
#[dialog_common::test]
fn it_refuses_a_read_of_no_node_named() -> Result<()> {
    for (text, unbound) in [
        (
            "(rule (deduce (?n :node/kind ?k)) (?n tree-node {:kind ?k}))",
            "this:",
        ),
        (
            "(rule (deduce (?c :node/kind \"child\")) (?n tree-span {:node ?c}))",
            "?n",
        ),
        (
            "(rule (deduce (look:1 :node/child* ?c)) (?n tree-span {:node ?c}))",
            "?n",
        ),
        (
            "(rule (deduce (look:1 :entry/part* ?t)) (?key key-part {:text ?t}))",
            "?key",
        ),
        (
            "(select {:l ?l :m ?m} (?l :look/open* ?m) (?n tree-node {:kind ?k}))",
            "?n",
        ),
    ] {
        let found = refused(text)?;
        assert!(
            matches!(found.as_slice(), [Error::Refused(why)] if why.contains(unbound)),
            "{text}: {found:?}"
        );
    }
    let alone = refused("(select (?n tree-node {:kind ?k}))")?;
    assert!(
        matches!(alone.as_slice(), [Error::Unshown(_, None)]),
        "{alone:?}"
    );
    for text in [
        "(rule (deduce (look:1 :node/kind ?k)) (_ tree-node {:kind ?k}))",
        "(rule (deduce (look:1 :node/kind ?k)) ({:of _} tree-node {:kind ?k}))",
        "(rule (deduce (look:1 :entry/part* ?t)) (_ key-part {:text ?t}))",
    ] {
        let found = refused(text)?;
        assert!(
            matches!(found.as_slice(), [Error::BlankInput(..)]),
            "{text}: {found:?}"
        );
    }
    Ok(())
}

/// A cell the read does not give is refused naming those it does, and a
/// cell's value is of the type the engine gives it.
#[dialog_common::test]
fn it_holds_a_read_to_its_cells_and_their_types() -> Result<()> {
    for (text, said) in [
        (
            "(rule (deduce (?n :node/kind ?k)) (_ :look/open* ?n) (?n tree-node {:king ?k}))",
            "`:king` is no cell `tree-node` gives: it gives `:anchor-selector`",
        ),
        (
            "(rule (deduce (?n :node/child* ?n)) (_ :look/open* ?n) (?n tree-node {:kind 1}))",
            "`:kind` is a value of the type `text`",
        ),
        (
            "(rule (deduce (?n :node/child* ?n)) (_ :look/open* ?n) (?n tree-node {:size -1}))",
            "`:size` is a value of the type `natural`",
        ),
        // What is read is held to its type as what is given is.
        (
            "(rule (deduce (?n :node/kind ?k)) (_ :look/open* ?n) (\"hello\" tree-node {:kind ?k}))",
            "`:of` is a value of the type `entity`",
        ),
        (
            "(rule (deduce (?n :entry/part* ?t)) (_ :look/open* ?n) (1 key-part {:text ?t}))",
            "`:of` is a value of the type `bytes`",
        ),
        (
            "(rule (deduce (?n :node/child* ?n)) (_ :look/open* ?n) (?n tree-node {:kind ?a :kind ?b}))",
            "gives `:kind` twice",
        ),
        (
            "(rule (deduce (?n :node/kind ?k)) (_ :look/open* ?n) (?n tree-node ?k))",
            "`:kind`",
        ),
        (
            "(rule (deduce (?n :node/kind ?k)) (_ :look/open* ?n) ({:at ?n} tree-node {:kind ?k}))",
            "`:of`",
        ),
    ] {
        let found = refused(text)?;
        assert!(
            matches!(found.as_slice(), [Error::Refused(why)] if why.contains(said)),
            "{text}: {found:?}"
        );
    }
    let text = "(rule (deduce (?n :node/kind ?c)) (_ :look/open* ?n) (?n tree-node {:count ?c}))";
    let found = refused(text)?;
    assert!(
        matches!(found.as_slice(), [Error::Mistyped(misfit)] if misfit.bound.contains("natural")),
        "{found:?}"
    );
    Ok(())
}

/// A node nobody holds answers nothing and stops nothing: the other nodes
/// open are read, and the branch is read and written as before.
#[dialog_common::test]
async fn it_reads_around_a_node_nobody_holds() -> Result<()> {
    let (mut notebook, root) = grown().await?;
    notebook.submit(RULES).await?;
    let nowhere = Entity::from_node(Blake3Hash::hash(b"nowhere").as_bytes())?;
    notebook
        .submit(&format!(
            "(assert (look:1 :look/open* {root})) (assert (look:1 :look/open* {nowhere}))"
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?n :node/kind ?k))").await?,
        [format!("({root} :node/kind \"index\")")]
    );
    notebook
        .submit("(assert (fill:1 :fill/v \"other\"))")
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (fill:1 :fill/v ?v))").await?,
        ["(fill:1 :fill/v \"other\")"]
    );
    Ok(())
}

/// What one replica stores another reads: its rules open the node there, and a
/// tree the reader holds no node of answers what its author reads of it.
#[dialog_common::test]
async fn it_reads_on_another_replica_what_its_author_reads() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    author.submit(CLAIMS).await?;
    author.submit(RULES).await?;

    // The tree of the head that was synced: a push sends no other.
    let root = grow(&mut author).await?;
    let (reader, branch) = origin.replica().await?;
    let mut other = Notebook::on(reader, branch)?;
    other.reopen(&[CLAIMS])?;
    let open = format!("(assert (look:1 :look/open* {root}))");
    for notebook in [&mut author, &mut other] {
        notebook.submit(&open).await?;
    }
    for select in [
        "(select (?n :node/kind ?k))",
        "(select (?n :node/count ?c))",
        "(select (?n :node/child* ?c))",
        "(select (?s :span/part* ?p))",
        "(select {:l ?l :n ?n} (?l :look/open* ?n) (?n tree-node {:kind ?k :scale ?s}))",
    ] {
        let expected = rows(&mut author, select).await?;
        assert!(!expected.is_empty(), "{select}");
        assert_eq!(rows(&mut other, select).await?, expected, "{select}");
    }
    let open = open_below(&mut other, &root).await?;
    assert_eq!(open_below(&mut author, &root).await?, open);
    let select = "(select (?e :entry/part* ?t))";
    let expected = rows(&mut author, select).await?;
    assert!(!expected.is_empty());
    assert_eq!(rows(&mut other, select).await?, expected);
    Ok(())
}

/// A cell given to `_` is one the rule does not read: the two are one rule.
#[dialog_common::test]
fn it_stores_one_rule_whether_an_unread_cell_is_written() -> Result<()> {
    let mut stored = BTreeSet::new();
    for cells in ["", " :at _"] {
        let rule = format!(
            "(rule (deduce (?e :entry/part* ?text))
               (_ :look/open* ?n) (?n tree-entry {{:entry ?e :key ?key{cells}}})
               (?key key-part {{:kind \"attribute\" :text ?text{cells}}}))"
        );
        let mut analyzer = Analyzer::new()?;
        let claims = check(&analyzer, CLAIMS);
        analyzer.applied(&claims);
        let checked = check(&analyzer, &rule);
        let [Step::Deduce(rule)] = checked.steps() else {
            anyhow::bail!("{:?}", checked.diagnostics());
        };
        stored.insert(rule.this().to_string());
    }
    assert_eq!(stored.len(), 1, "{stored:?}");
    Ok(())
}

/// What a rule concludes one of a subject is determined where the subject is a
/// node, or the entity of a span, an entry or a part; a node's children are
/// several.
#[dialog_common::test]
fn it_holds_one_value_of_a_row_and_several_of_a_node() -> Result<()> {
    for text in [
        "(rule (deduce (?n :node/kind ?k)) (_ :look/open* ?n) (?n tree-node {:kind ?k}))",
        "(rule (deduce (?s :node/count ?at)) (_ :look/open* ?n) (?n tree-span {:span ?s :at ?at}))",
        "(rule (deduce (?e :entry/state ?s)) (_ :look/open* ?n) (?n tree-entry {:entry ?e :state ?s}))",
        "(rule (deduce (?p :entry/state ?t))
           (_ :look/open* ?n) (?n tree-entry {:key ?k}) (?k key-part {:part ?p :text ?t}))",
        "(rule (deduce (?n :node/count ?c)) (_ :look/open* ?n) (?n tree-span {:at 0 :scale ?c}))",
    ] {
        let found = refused(text)?;
        assert!(found.is_empty(), "{text}: {found:?}");
    }
    let text = "(rule (deduce (?n :node/count ?at)) (_ :look/open* ?n) (?n tree-span {:at ?at}))";
    let found = refused(text)?;
    assert!(
        matches!(
            found.as_slice(),
            [Error::Shape(ShapeError::Undetermined(hole))] if hole == "at"
        ),
        "{found:?}"
    );
    Ok(())
}

/// A value too long for a key is read by the entity its entry gives, and the
/// entries that hold theirs give no such entity, so a rule that reads it is
/// of the one entry.
#[dialog_common::test]
async fn it_reads_a_spilled_value_by_its_entry() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :entry/spill :the xyz.entry/spill :as entity)
             (rule (deduce (?e :entry/spill ?asset))
               (_ :look/open* ?n) (?n tree-entry {:entry ?e :spill ?asset}))
             (rule (deduce (?asset :node/child* ?asset))
               (_ :look/open* ?n) (?n tree-entry {:spill ?asset})
               (?asset tree-value {:bytes ?bytes}))",
        )
        .await?;
    let long = "x".repeat(10 * 1024);
    notebook
        .submit(&format!(
            "(assert (fill:1 :fill/v \"{long}\")) (assert (fill:2 :fill/v \"short\"))"
        ))
        .await?;
    let root = root(&notebook)?;
    notebook
        .submit(&format!("(assert (look:1 :look/open* {root}))"))
        .await?;
    open_below(&mut notebook, &root).await?;
    let spilled = rows(&mut notebook, "(select (?e :entry/spill ?s))").await?;
    let assets = values(&spilled);
    assert_eq!(assets.len(), 1, "{spilled:?}");
    let read = rows(&mut notebook, "(select (?a :node/child* ?a))").await?;
    assert_eq!(values(&read), assets);
    Ok(())
}
