//! A live query answers what a fresh read does where another layer holds a
//! value of a cell the query reads (#1395).
//!
//! The query reads the primary, or the layer it names or binds. A write
//! moves the cell in one layer and leaves another value of it in the next;
//! which rows it reaches is found by the bodies the query evaluates, each
//! member read in the layer the query reads it in.

// The commits publish through `CommitTransaction::publish`: one writer, so
// no race to lose.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, bail};
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Query, Step, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::ConceptConclusion;
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};

const CLAIMS: &str = r#"
(claim (:i/key natural) :app.item/key)
(claim (:i/body text) :app.item/body)
(claim (:i/hide text) :app.item/hide)
(claim (:w/lo natural) :app.window/lo)
(claim (:w/hi natural) :app.window/hi)
(claim (:w/pre text) :app.window/pre)
(claim (:o/shown text) :app.out/shown)
(claim (:o/top natural) :app.out/top)"#;

/// The items of a window by their key.
const WINDOW: &str = "(w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?i :i/key ?k) (?lo <= ?k) (?k < ?hi)";

const SELECT: &str = "(select (?i :o/row* {:k ?k :b ?b}))";

/// Rules that read the window, and a select of what they conclude.
fn programs() -> Vec<(String, &'static str)> {
    let row = |body: &str| format!("(concept (?i :o/row* {{:k ?k :b ?b}}) {body})");
    let shown = format!("(deduce (?i :o/shown ?b) {WINDOW} (?i :i/body ?b))");
    let through = row("(?i :o/shown ?b) (?i :i/key ?k)");
    let by_variable = "(concept (?i :o/row* {:w ?w :k ?k :b ?b}) (?w :w/lo ?lo) (?w :w/hi ?hi)
        (?i :i/key ?k) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))";
    vec![
        // The window named, and a variable.
        (row(&format!("{WINDOW} (?i :i/body ?b)")), SELECT),
        (
            by_variable.into(),
            "(select (?i :o/row* {:w w:1 :k ?k :b ?b}))",
        ),
        // A layer named by the read, and one it binds.
        (
            by_variable.into(),
            "(select (?i :o/row* {:w w:1 :k ?k :b ?b} :in :session))",
        ),
        (
            by_variable.into(),
            "(select (?i :o/row* {:w w:1 :k ?k :b ?b} :in ?at))",
        ),
        // Two rules, and a relation a rule derives read by another.
        (
            format!("{shown} (deduce (?i :o/shown ?p) (?i :i/hide _) (w:1 :w/pre ?p)) {through}"),
            SELECT,
        ),
        (format!("{shown} {through}"), SELECT),
        (
            format!(
                "(deduce (w:2 :o/top ?t) (w:1 :w/lo ?a) ({{:of ?a :with 3}} math/sum ?t)) {}",
                row("(w:2 :o/top ?t) (?i :i/key ?k) (?t <= ?k) (?i :i/body ?b)")
            ),
            SELECT,
        ),
        (
            format!(
                "{shown} {}",
                row("(?i :i/key ?k) (?i :i/body ?b) (unless (?i :o/shown _))")
            ),
            SELECT,
        ),
        // The cell under `unless`, alone.
        (
            row(r#"(?i :i/key ?k) (?i :i/body ?b) (unless (w:1 :w/pre "dark"))"#),
            SELECT,
        ),
        // Every member but the one under `unless` names its layer.
        (
            row(
                r#"(?i :i/key ?k :in :memory) (?i :i/body ?b :in :memory) (unless (w:1 :w/pre "dark"))"#,
            ),
            "(select (?i :o/row* {:k ?k :b ?b} :in ?at))",
        ),
        // The greatest key of the window.
        (
            format!("(concept (w:1 :o/row* {{:k (max ?k) :b ?p}}) {WINDOW} (w:1 :w/pre ?p))"),
            SELECT,
        ),
    ]
}

/// A stack over 16 items, and the analyzer its documents are checked by.
struct Space<E> {
    env: E,
    branch: Branch,
    stack: Stack,
    analyzer: Analyzer,
}

impl<E: Writer> Space<E> {
    async fn submit(&mut self, text: &str) -> Result<()> {
        let checked = check(&mut self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (staged, _) = stage(self.stack.transaction(), &checked, &self.env).await?;
        staged.commit().publish().perform(&self.env).await?;
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    /// Asserts that `select`, asked before `writes` and polled after each,
    /// says after each what it does asked anew.
    async fn agrees(&mut self, select: &str, writes: &[String]) -> Result<()> {
        let checked = check(&mut self.analyzer.clone(), select);
        let queries: Vec<&Query> = (checked.steps().iter())
            .filter_map(|step| match step {
                Step::Query(query) => Some(&**query),
                _ => None,
            })
            .collect();
        let [query] = queries[..] else {
            bail!("{select}: {:?}", checked.refusals().collect::<Vec<_>>());
        };
        let _standing = Live::over(self.stack.clone()).standing(query)?;
        let mut kept = self.stack.subscription(query.select.clone());
        kept.poll(&self.env).await?;
        for (at, write) in writes.iter().enumerate() {
            self.submit(write).await?;
            kept.poll(&self.env).await?;
            let mut fresh = self.stack.subscription(query.select.clone());
            fresh.poll(&self.env).await?;
            let so_far = &writes[..=at];
            assert_eq!(
                said(query, kept.results())?,
                said(query, fresh.results())?,
                "{select} after {so_far:#?}"
            );
        }
        Ok(())
    }
}

fn said(query: &Query, rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut said = rows
        .iter()
        .map(|row| Ok(query.row(row)?.to_string()))
        .collect::<Result<Vec<_>>>()?;
    said.sort();
    Ok(said)
}

async fn space() -> Result<Space<impl Writer>> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut declared = branch.transaction();
    for name in ["memory:a", "memory:b"] {
        declared = declared.assert(LayerDeclaration::new(name.parse()?, LayerType::Branch));
    }
    declared.commit().publish().perform(&env).await?;
    branch.refresh(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    let mut space = Space {
        env,
        branch,
        stack,
        analyzer: Analyzer::new()?,
    };
    let mut items = String::from(CLAIMS);
    for at in 0..16 {
        let hide = if at % 5 == 0 { r#" :i/hide "h""# } else { "" };
        items += &format!(
            "(assert (i:{at} :i/key {at} :i/body \"b{}\"{hide}))\n",
            at % 7
        );
    }
    items += r#"(assert (w:1 :w/lo 5 :w/hi 11 :w/pre "dark"))"#;
    space.submit(&items).await?;
    Ok(space)
}

/// The window is moved in another layer, and then in the primary, up and
/// down, with the other layer's value of the cell beside it throughout.
#[dialog_common::test]
async fn it_keeps_a_live_query_beside_another_layers_value() -> Result<()> {
    for layers in [
        &[":session"][..],
        &["session:state"],
        &["memory:a"],
        &[":session", "memory:a"],
        &["memory:a", "memory:b"],
    ] {
        for (rules, select) in programs() {
            let mut space = space().await?;
            space.submit(&rules).await?;
            let mut writes: Vec<String> = layers
                .iter()
                .map(|layer| format!(
                        r#"(assert (w:1 :w/lo 6 :in {layer})) (assert (w:1 :w/pre "light" :in {layer}))"#
                    ))
                .collect();
            for write in [
                "(assert (w:1 :w/lo 1))",
                "(assert (w:1 :w/lo 3))",
                r#"(assert (w:1 :w/pre "dim"))"#,
                "(assert (w:1 :w/hi 9))",
                r#"(assert (w:1 :w/pre "dark"))"#,
                "(retract (w:1 :w/lo 3))",
            ] {
                writes.push(write.into());
            }
            for layer in layers {
                writes.push(format!("(retract (w:1 :w/lo 6 :in {layer}))"));
            }
            space.agrees(select, &writes).await?;
        }
    }
    Ok(())
}

/// Writes drawn at random, each into the primary or a layer beside it.
#[dialog_common::test]
async fn it_keeps_a_live_query_through_writes_in_every_layer() -> Result<()> {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut below = |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) % bound
    };
    let places = ["", " :in :session", " :in session:state", " :in memory:a"];
    for (rules, select) in programs() {
        let mut space = space().await?;
        space.submit(&rules).await?;
        let mut writes = Vec::new();
        for _ in 0..12 {
            let place = places[below(4) as usize];
            let (item, key) = (below(16), below(16));
            let fact = match below(8) {
                0..=2 => format!("w:1 :w/lo {key}"),
                3 => format!("w:1 :w/hi {key}"),
                4 => format!("w:1 :w/pre \"{}\"", ["dark", "dim"][below(2) as usize]),
                5 => format!("i:{item} :i/key {key}"),
                6 => format!("i:{item} :i/hide \"h\""),
                _ => format!("i:{item} :i/body \"b{}\"", below(3)),
            };
            let verb = ["assert", "assert", "assert", "retract"][below(4) as usize];
            writes.push(format!("({verb} ({fact}{place}))"));
        }
        space.agrees(select, &writes).await?;
    }
    Ok(())
}

/// A rule reads another's relation in a layer it finds in a fact. The
/// other names a layer for every member but the one under `unless`, which is
/// read in the layer found: what a read of no layer, or of each, would not
/// ask of it.
#[dialog_common::test]
async fn it_keeps_a_live_query_that_finds_the_layer_it_reads() -> Result<()> {
    let mut space = space().await?;
    space
        .submit(
            r#"
            (claim (:w/at entity) :app.window/at)
            (deduce (?i :o/shown ?b) (?i :i/body ?b :in :memory) (unless (w:1 :w/pre "dark")))
            (concept (?i :o/row* {:k ?k :b ?b})
                (w:1 :w/at ?at) (?i :i/key ?k) (?i :o/shown ?b :in ?at))
            (assert (w:1 :w/at session:a))"#,
        )
        .await?;
    let writes = [
        r#"(assert (w:1 :w/pre "dark" :in session:a))"#,
        r#"(retract (w:1 :w/pre "dark" :in session:a))"#,
        r#"(assert (w:1 :w/pre "dim" :in session:a))"#,
        r#"(assert (w:1 :w/pre "dark" :in session:a))"#,
        "(assert (w:1 :w/at session:b))",
        r#"(assert (w:1 :w/pre "dark" :in session:b))"#,
        r#"(retract (w:1 :w/pre "dark" :in session:b))"#,
    ];
    space.agrees(SELECT, &writes.map(String::from)).await
}
