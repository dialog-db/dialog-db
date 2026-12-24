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

const GRAPH: &str = r#"
(claim (:g/a natural) :app.graph/a)
(claim (:g/p entity) :app.graph/p)
(claim (:d/a natural) :app.derived/a)
(claim (:d/b* natural) :app.derived/b)
(claim (:d/r* entity) :app.derived/r)"#;

/// What rules conclude of the graph, a select of it, facts, and writes.
type Case<'a> = (&'a str, &'a str, &'a str, &'a [&'a str]);

async fn keeps(cases: &[Case<'_>]) -> Result<()> {
    for (rules, select, facts, writes) in cases {
        let mut space = space().await?;
        for document in [GRAPH, rules, facts] {
            space.submit(document).await?;
        }
        let writes: Vec<String> = writes.iter().map(|write| write.to_string()).collect();
        space.agrees(select, &writes).await?;
    }
    Ok(())
}

/// One poll in which the session takes the value the primary was read as,
/// and the primary moves on: the value is asserted in one layer and stops
/// being read in the other.
#[dialog_common::test]
async fn it_keeps_a_live_query_where_a_value_moves_to_another_layer() -> Result<()> {
    let concept = "(concept (?x :o/row* {:v ?v}) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))";
    let derived = "(deduce (?x :d/b* ?v) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))";
    let mut cases = Vec::new();
    let rows = [
        (concept, "(select (?x :o/row* ?r))"),
        (derived, "(select (?x :d/b* ?v))"),
        (derived, "(select (?x :d/b* ?v :in :memory))"),
    ];
    for (rules, select) in rows {
        cases.push((
            rules,
            select,
            "(assert (e:0 :g/a 3)) (assert (e:4 :g/a 4)) (assert (e:0 :g/a 1 :in :session))",
            &["(assert (e:0 :g/a 3 :in :session)) (assert (e:0 :g/a 5))"][..],
        ));
        cases.push((
            rules,
            select,
            "(assert (e:0 :g/a 3)) (assert (e:4 :g/a 4)) (assert (e:0 :g/a 1 :in memory:a))",
            &["(assert (e:0 :g/a 3 :in memory:a)) (assert (e:0 :g/a 5))"][..],
        ));
    }
    keeps(&cases).await
}

/// A body reads, in a layer it finds in a fact, a relation whose rule names
/// its own layers. Such a rule answers in more layers for a reader that has
/// bound the layer than for one that has not, so a row read for its entity
/// alone may differ from the same row of the whole read.
#[dialog_common::test]
async fn it_keeps_a_live_query_over_a_rule_that_names_its_layers() -> Result<()> {
    let pinned = "(deduce (?x :d/a ?v) (?x :g/a ?v :in memory:a))";
    let body = "(e:0 :g/a ?lo :in ?l) (?x :d/a ?v :in ?l) (?lo <= ?v)";
    let greatest = format!("{pinned} (concept (?x :o/row* {{:v (max ?v)}}) {body})");
    let every = format!("{pinned} (concept (?x :o/row* {{:v ?v}}) {body})");
    let through = "(deduce (?x :d/r* ?y) (?x :g/p ?y :in _))
        (deduce (?x :d/b* ?v) (?x :d/r* ?y) (?y :g/a ?v))";
    let facts = "(assert (e:0 :g/a 2 :in :session)) (assert (e:4 :g/a 3 :in memory:a))";
    let row = "(select (?x :o/row* ?r :in memory:a))";
    keeps(&[
        (&greatest, row, facts, &["(assert (e:0 :g/a 4))"]),
        (&every, row, facts, &["(assert (e:0 :g/a 4))"]),
        (
            through,
            "(select (?x :d/b* ?v :in ?at))",
            "(assert (e:4 :g/p e:0 :in :session))",
            &["(assert (e:0 :g/a 4))", "(assert (e:0 :g/a 5))"],
        ),
    ])
    .await
}

/// A rule's new value takes the place of the one another rule says of a
/// relation read as one value: what read the old one no longer holds, though
/// no fact it stood on went away.
#[dialog_common::test]
async fn it_keeps_a_live_query_over_a_derived_value_another_replaces() -> Result<()> {
    let rules = "(deduce (?x :d/a ?v) (?x :g/a ?v))
        (deduce (?x :d/a ?v) (?x :g/p ?y) (?y :g/a ?v))";
    let through = format!("{rules} (concept (?y :o/row* {{:v ?v}}) (?y :g/p ?x) (?x :d/a ?v))");
    let facts = "(assert (e:2 :g/a 4 :g/p e:1)) (assert (e:0 :g/p e:2))";
    let writes: &[&str] = &[
        "(assert (e:1 :g/a 0))",
        "(assert (e:1 :g/a 9))",
        "(retract (e:1 :g/a 9))",
        "(assert (e:1 :g/a 4))",
        "(assert (e:1 :g/a 0 :in :session))",
        "(assert (e:1 :g/a 0 :in memory:a))",
        "(assert (e:2 :g/a 4 :in memory:a))",
    ];
    let mut cases: Vec<Case<'_>> = Vec::new();
    for select in [
        "(select (?y :g/p ?x) (?x :d/a 4))",
        "(select (?y :g/p ?x) (?x :d/a ?v))",
        "(select (?y :g/p ?x) (?x :d/a ?v) (?v <= 4))",
        "(select (?y :g/p ?x) (unless (?x :d/a 4)))",
        "(select (?y :g/p ?x) (?x :d/a 4 :in memory:a))",
        "(select (?y :g/p ?x) (?x :d/a ?v :in ?at))",
    ] {
        cases.push((rules, select, facts, writes));
    }
    keeps(&cases).await?;
    keeps(&[(&through, "(select (?y :o/row* ?r))", facts, writes)]).await?;

    // The same with and without a claim of the cell in another layer.
    let rules = "(deduce (?x :d/a ?lo) (e:0 :g/a ?lo) (?x :g/p _))
        (deduce (?x :d/a ?v) (?x :g/p ?y) (?y :g/a ?v))";
    let select = "(select (?y :g/a ?lo) (?y :g/p _) (?x :d/a ?v) (?lo <= ?v))";
    let facts = "(assert (e:0 :g/a 5 :g/p e:3))";
    let beside = format!("{facts} (assert (e:3 :g/a 3 :in memory:b))");
    let writes: &[&str] = &["(assert (e:3 :g/a 2))"];
    keeps(&[
        (rules, select, facts, writes),
        (rules, select, &beside, writes),
    ])
    .await
}

/// A cell of the row's own entity asked for one value under `unless`, in a
/// body that reads a derived relation too: the value it had stays beneath
/// the one written, and neither the write nor what it asserts names it.
#[dialog_common::test]
async fn it_keeps_a_live_query_over_a_value_a_write_covers() -> Result<()> {
    let rules = "(deduce (?x :d/a ?v) (?x :g/a ?v :in memory:a))
        (deduce (?x :d/b* ?v) (?x :d/a ?v) (unless (?x :g/p e:1)))";
    keeps(&[(
        rules,
        "(select (?x :d/b* ?v) (?x :g/a ?w))",
        "(assert (e:0 :g/a 5 :g/p e:1)) (assert (e:0 :g/a 1 :in memory:a))
         (assert (e:0 :g/p e:3 :in :session))",
        &["(assert (e:0 :g/p e:4))", "(assert (e:0 :g/p e:1))"],
    )])
    .await
}

/// A rule on a cycle is withdrawn, and a fact written, with one poll for
/// both. The search follows the rules as they stand after, and its join on
/// the state before meets the rule that was, where a read in a layer of what
/// a cycle derives is refused. The query is then read whole.
#[dialog_common::test]
async fn it_keeps_a_live_query_where_a_rule_on_a_cycle_is_withdrawn() -> Result<()> {
    let cycle = "(deduce (?x :d/r* ?z) (?x :d/r* ?y) (?y :g/p ?z))";
    let rules = "(deduce (?x :d/b* ?v) (?x :d/r* ?y) (?y :g/a ?v))
        (concept (?x :o/row* {:y ?y :v ?v :w ?w})
            (?x :g/a ?v) (?x :g/p ?y) (?y :d/b* ?w) (unless (?x :d/r* e:2)))";
    let mut space = space().await?;
    for document in [GRAPH, rules, "(assert (e:2 :g/p e:3))"] {
        space.submit(document).await?;
    }
    let asked = check(&mut space.analyzer.clone(), "(select (e:2 :o/row* ?r))");
    let Some(Step::Query(query)) = asked
        .steps()
        .iter()
        .find(|step| matches!(step, Step::Query(_)))
    else {
        bail!("{:?}", asked.refusals().collect::<Vec<_>>());
    };
    let concluded = check(&mut space.analyzer.clone(), cycle);
    let Some(Step::Deduce(rule)) =
        (concluded.steps().iter()).find(|step| matches!(step, Step::Deduce(_)))
    else {
        bail!("{:?}", concluded.refusals().collect::<Vec<_>>());
    };
    let _standing = Live::over(space.stack.clone()).standing(&**query)?;
    let mut kept = space.stack.subscription(query.select.clone());
    kept.poll(&space.env).await?;
    space.submit(cycle).await?;
    kept.poll(&space.env).await?;

    let withdrawal = space.stack.transaction().retract(&**rule);
    withdrawal.commit().publish().perform(&space.env).await?;
    space.branch.refresh(&space.env).await?;
    for write in ["(assert (e:2 :g/a 5))", "(assert (e:2 :g/a 6))"] {
        space.submit(write).await?;
        kept.poll(&space.env).await?;
        let mut fresh = space.stack.subscription(query.select.clone());
        fresh.poll(&space.env).await?;
        assert_eq!(said(query, kept.results())?, said(query, fresh.results())?);
    }
    Ok(())
}

/// ZZ walk
#[dialog_common::test]
async fn zz_walk() -> Result<()> {
    let from: u64 = std::env::var("FROM").map_or(0, |s| s.parse().unwrap());
    let to: u64 = std::env::var("TO").map_or(100, |s| s.parse().unwrap());
    let rules = [
        "(deduce (?x :d/a ?v) (?x :g/a ?v))",
        "(deduce (?x :d/a ?v) (?x :g/p ?y) (?y :g/a ?v))",
        "(deduce (?x :d/a ?v) (?x :g/a ?v :in memory:a))",
        "(deduce (?x :d/b* ?v) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))",
        "(deduce (?x :d/b* ?v) (?x :d/r* ?y) (?y :g/a ?v))",
        "(deduce (?x :d/b* ?v) (?x :d/a ?v) (unless (?x :g/p e:1)))",
        "(deduce (?x :d/b* ?v) (?x :g/p ?y) (?y :d/a ?v))",
        "(deduce (?x :d/r* ?y) (?x :g/p ?y))",
        "(deduce (?x :d/r* ?y) (?x :g/p ?y :in _))",
        "(concept (?x :o/row* {:v ?v}) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))",
        "(concept (?x :o/row* {:v ?v}) (?x :g/p ?y) (?y :d/a ?v))",
        "(concept (?x :o/row* {:v ?v}) (?x :g/a ?v) (unless (e:1 :g/a ?v)))",
        "(concept (?x :o/row* {:v (max ?v)}) (?x :g/p ?y) (?y :d/b* ?v))",
        "(concept (?x :o/row* {:v ?v}) (e:0 :g/a ?lo :in ?l) (?x :d/a ?v :in ?l) (?lo <= ?v))",
    ];
    let bodies = ["(?x :o/row* {:v ?v}AT)", "(?x :d/a ?vAT)", "(?x :d/b* ?vAT)", "(?y :g/p ?x) (?x :d/a 4)", "(?y :g/p ?x) (?x :d/a ?v)", "(?x :d/b* ?v) (?x :g/a ?w)"];
    let ats = ["", " :in :session", " :in memory:a", " :in ?at", " :in :memory", " :in session:state"];
    let (mut steps, mut wrong, mut errs) = (0, 0, 0);
    for seed in from..to {
        let mut state = 0x9e37_79b9_7f4a_7c15u64.wrapping_mul(seed + 1) | 1;
        let mut below = |bound: usize| { state ^= state << 13; state ^= state >> 7; state ^= state << 17; (state >> 11) as usize % bound };
        let mut space = space().await?;
        space.submit(GRAPH).await?;
        let mut history: Vec<String> = Vec::new();
        for _ in 0..(1 + below(5)) { let r = rules[below(rules.len())]; if !history.iter().any(|h| h == r) { history.push(r.into()); } }
        history.push(rules[9].into());
        for h in &history { space.submit(h).await?; }
        let mut kept = Vec::new();
        for _ in 0..3 {
            let text = format!("(select {})", bodies[below(bodies.len())].replace("AT", ats[below(ats.len())]));
            let checked = check(&mut space.analyzer.clone(), &text);
            let query = checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None });
            let Some(query) = query else { continue };
            let standing = Live::over(space.stack.clone()).standing(&query)?;
            let mut sub = space.stack.subscription(query.select.clone());
            if sub.poll(&space.env).await.is_err() { continue; }
            kept.push((text, query, standing, sub, false));
        }
        let two = below(3) == 0;
        for _ in 0..24 {
            let mut doc = String::new();
            for _ in 0..(1 + if two { below(2) } else { 0 }) {
                let place = ["", "", " :in :session", " :in session:state", " :in memory:a"][below(5)];
                let e = below(5);
                let fact = match below(3) { 0 => format!("e:{e} :g/p e:{}", below(5)), _ => format!("e:{e} :g/a {}", below(6)) };
                let verb = ["assert", "assert", "assert", "retract"][below(4)];
                doc += &format!("({verb} ({fact}{place})) ");
            }
            if space.submit(&doc).await.is_err() { continue; }
            history.push(doc);
            for (text, query, _, sub, broken) in &mut kept {
                if *broken { continue; }
                steps += 1;
                let polled = sub.poll(&space.env).await.is_ok();
                let mut fresh = space.stack.subscription(query.select.clone());
                let asked = fresh.poll(&space.env).await.is_ok();
                if !polled || !asked { errs += 1; *broken = true; continue; }
                let (mut a, mut b) = (said(query, sub.results())?, said(query, fresh.results())?);
                a.dedup(); b.dedup();
                if a != b { wrong += 1; *broken = true; eprintln!("ZZ seed {seed} {text}\n  live {a:?}\n  fresh {b:?}\n  {history:#?}"); }
            }
        }
    }
    eprintln!("TOTAL steps {steps} wrong {wrong} errors {errs}");
    Ok(())
}

/// ZZ walk
#[dialog_common::test]
async fn zz_walk_rec() -> Result<()> {
    let from: u64 = std::env::var("FROM").map_or(0, |s| s.parse().unwrap());
    let to: u64 = std::env::var("TO").map_or(100, |s| s.parse().unwrap());
    let starts = [
        "(deduce (?x :d/t* ?v) (?x :d/b* ?v))",
        "(deduce (?x :d/t* ?v) (?x :d/a ?v))",
        "(deduce (?x :d/t* ?v) (?x :g/a ?v) (?x :d/r* _))",
        "(deduce (?x :d/t* ?v) (?x :g/a ?v) (unless (?x :d/r* e:1)))",
        "(deduce (?x :d/t* ?v) (?x :g/a ?v) (unless (?x :d/a 4)))",
    ];
    let nexts = [
        "(deduce (?x :d/t* ?v) (?x :g/p ?y) (?y :d/t* ?v))",
        "(deduce (?x :d/t* ?v) (?x :d/r* ?y) (?y :d/t* ?v))",
        "(deduce (?x :d/t* ?v) (?x :d/r* ?y) (?y :d/t* ?v) (?x :d/a _))",
        "(deduce (?x :d/t* ?v) (?x :g/p ?y) (?y :d/t* ?v) (unless (?y :d/b* 3)))",
    ];
    let rules = [
        "(deduce (?x :d/a ?v) (?x :g/a ?v))",
        "(deduce (?x :d/a ?v) (?x :g/p ?y) (?y :g/a ?v))",
        "(deduce (?x :d/a ?v) (?x :g/a ?v :in memory:a))",
        "(deduce (?x :d/b* ?v) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))",
        "(deduce (?x :d/b* ?v) (?x :d/r* ?y) (?y :g/a ?v))",
        "(deduce (?x :d/b* ?v) (?x :d/a ?v) (unless (?x :g/p e:1)))",
        "(deduce (?x :d/b* ?v) (?x :g/p ?y) (?y :d/a ?v))",
        "(deduce (?x :d/r* ?y) (?x :g/p ?y))",
        "(deduce (?x :d/r* ?y) (?x :g/p ?y :in _))",
        "(concept (?x :o/row* {:v ?v}) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))",
        "(concept (?x :o/row* {:v ?v}) (?x :g/p ?y) (?y :d/a ?v))",
        "(concept (?x :o/row* {:v ?v}) (?x :g/a ?v) (unless (e:1 :g/a ?v)))",
        "(concept (?x :o/row* {:v (max ?v)}) (?x :g/p ?y) (?y :d/b* ?v))",
        "(concept (?x :o/row* {:v ?v}) (e:0 :g/a ?lo :in ?l) (?x :d/a ?v :in ?l) (?lo <= ?v))",
    ];
    let bodies = ["(?x :d/t* ?vAT)", "(?x :d/t* ?v)", "(?x :d/t* ?v) (?x :g/a ?w)", "(?y :g/p ?x) (?x :d/t* ?v)"];
    let ats = ["", " :in :session", " :in memory:a", " :in ?at", " :in :memory", " :in session:state"];
    let (mut steps, mut wrong, mut errs) = (0, 0, 0);
    for seed in from..to {
        let mut state = 0x9e37_79b9_7f4a_7c15u64.wrapping_mul(seed + 1) | 1;
        let mut below = |bound: usize| { state ^= state << 13; state ^= state >> 7; state ^= state << 17; (state >> 11) as usize % bound };
        let mut space = space().await?;
        space.submit(GRAPH).await?;
        let mut history: Vec<String> = Vec::new();
        for _ in 0..(1 + below(5)) { let r = rules[below(rules.len())]; if !history.iter().any(|h| h == r) { history.push(r.into()); } }
        history.push(rules[9].into());
        history.insert(0, "(claim (:d/t* integer) :demo.d/t)".into());
        if std::env::var("SIMPLE").is_ok() {
            history.push("(deduce (?x :d/t* ?v) (?x :g/a ?v))".into());
            history.push(nexts[0].into());
        } else {
        history.push(starts[below(starts.len())].into());
        history.push(nexts[below(nexts.len())].into());
        }
        for h in &history { space.submit(h).await?; }
        let mut kept = Vec::new();
        for _ in 0..3 {
            let text = format!("(select {})", bodies[below(bodies.len())].replace("AT", ats[below(ats.len())]));
            let checked = check(&mut space.analyzer.clone(), &text);
            let query = checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None });
            let Some(query) = query else { continue };
            let standing = Live::over(space.stack.clone()).standing(&query)?;
            let mut sub = space.stack.subscription(query.select.clone());
            if sub.poll(&space.env).await.is_err() { continue; }
            kept.push((text, query, standing, sub, false));
        }
        let two = below(3) == 0;
        for _ in 0..24 {
            let mut doc = String::new();
            for _ in 0..(1 + if two { below(2) } else { 0 }) {
                let place = ["", "", " :in :session", " :in session:state", " :in memory:a"][below(5)];
                let e = below(5);
                let fact = match below(3) { 0 => format!("e:{e} :g/p e:{}", below(5)), _ => format!("e:{e} :g/a {}", below(6)) };
                let verb = ["assert", "assert", "assert", "retract"][below(4)];
                doc += &format!("({verb} ({fact}{place})) ");
            }
            if space.submit(&doc).await.is_err() { continue; }
            history.push(doc);
            for (text, query, _, sub, broken) in &mut kept {
                if *broken { continue; }
                steps += 1;
                let polled = sub.poll(&space.env).await.is_ok();
                let mut fresh = space.stack.subscription(query.select.clone());
                let asked = fresh.poll(&space.env).await.is_ok();
                if !polled || !asked { errs += 1; *broken = true; continue; }
                let (mut a, mut b) = (said(query, sub.results())?, said(query, fresh.results())?);
                a.dedup(); b.dedup();
                if a != b { wrong += 1; *broken = true; eprintln!("ZZ seed {seed} {text}\n  live {a:?}\n  fresh {b:?}\n  {history:#?}"); }
            }
        }
    }
    eprintln!("TOTAL steps {steps} wrong {wrong} errors {errs}");
    Ok(())
}
