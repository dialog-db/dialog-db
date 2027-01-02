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
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Query, Step, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::ConceptConclusion;
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};

const CLAIMS: &str = r#"
(concept :i/key :the app.item/key :as natural)
(concept :i/body :the app.item/body :as text)
(concept :i/hide :the app.item/hide :as text)
(concept :w/lo :the app.window/lo :as natural)
(concept :w/hi :the app.window/hi :as natural)
(concept :w/pre :the app.window/pre :as text)
(concept :o/shown :the app.out/shown :as text)
(concept :o/top :the app.out/top :as natural)"#;

/// The items of a window by their key.
const WINDOW: &str = "(w:1 :w/lo ?lo) (w:1 :w/hi ?hi) (?i :i/key ?k) (?lo <= ?k) (?k < ?hi)";

const SELECT: &str = "(?i :o/row* {:k ?k :b ?b})";

const WINDOWED: &str = "(?i :o/row* {:w w:1 :k ?k :b ?b})";

/// Rules that read the window, and a select of what they conclude.
fn programs() -> Vec<(String, &'static str)> {
    let row = |body: &str| {
        format!(
            "(concept :o/row :the demo.o/row :as {{:b text :k natural}})
                                    (rule (deduce (?i :o/row* {{:k ?k :b ?b}})) {body})"
        )
    };
    let shown = format!("(rule (deduce (?i :o/shown ?b)) {WINDOW} (?i :i/body ?b))");
    let through = row("(?i :o/shown ?b) (?i :i/key ?k)");
    let by_variable = "(concept :o/row :the demo.o/row :as {:b text :k natural :w entity})
                       (rule (deduce (?i :o/row* {:w ?w :k ?k :b ?b})) (?w :w/lo ?lo) (?w :w/hi ?hi)
        (?i :i/key ?k) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))";
    let window_in = |layer: &str| {
        format!(
            "(concept :o/row :the demo.o/row :as {{:b text :k natural :w entity}})
             (rule (deduce (?i :o/row* {{:w ?w :k ?k :b ?b}})) (?w :w/lo ?lo :in {layer})
               (?w :w/hi ?hi) (?i :i/key ?k) (?lo <= ?k) (?k < ?hi) (?i :i/body ?b))"
        )
    };
    vec![
        // The window named, and a variable.
        (row(&format!("{WINDOW} (?i :i/body ?b)")), SELECT),
        (by_variable.into(), WINDOWED),
        // The window of a layer the members name, of every one, and of one
        // they bind.
        (window_in(":session"), WINDOWED),
        (window_in("_"), WINDOWED),
        (window_in("?at"), WINDOWED),
        // Two rules, and a relation a rule derives read by another.
        (
            format!(
                "{shown} (rule (deduce (?i :o/shown ?p)) (?i :i/hide _) (w:1 :w/pre ?p)) {through}"
            ),
            SELECT,
        ),
        (format!("{shown} {through}"), SELECT),
        (
            format!(
                "(rule (deduce (w:2 :o/top ?t)) (w:1 :w/lo ?a) ([?a 3] math-sum ?t)) {}",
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
            SELECT,
        ),
        // The greatest key of the window.
        (
            format!(
                "(concept :o/row :the demo.o/row :as {{:b any :k any}})
                     (rule (deduce (w:1 :o/row* (max {{:k ?k :b ?p}} :by ?k))) {WINDOW} (w:1 :w/pre ?p))"
            ),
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
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (staged, _) = stage(
            self.stack.transaction(),
            &self.analyzer,
            &checked,
            &self.env,
        )
        .await?;
        staged.commit().publish().perform(&self.env).await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    /// Asserts that `select`, asked before `writes` and polled after each,
    /// says after each what it does asked anew.
    async fn agrees(&mut self, select: &str, writes: &[String]) -> Result<()> {
        let checked = check(&self.analyzer, select);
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
    space_with(&["memory:a", "memory:b"]).await
}

/// A stack with the durable layers named.
async fn space_with(layers: &[&str]) -> Result<Space<impl Writer>> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut declared = branch.transaction();
    for name in layers {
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

/// A member under `unless` read in a layer the rule finds in a fact.
#[dialog_common::test]
async fn it_keeps_a_live_query_that_finds_the_layer_it_reads() -> Result<()> {
    let mut space = space().await?;
    space
        .submit(
            r#"
            (concept :w/at :the app.window/at :as entity)
            (concept :o/row :the demo.o/row :as {:b text :k natural})
            (rule (deduce (?i :o/row* {:k ?k :b ?b}))
                (w:1 :w/at ?at) (?i :i/key ?k) (?i :i/body ?b)
                (unless (w:1 :w/pre "dark" :in ?at)))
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

/// A row derived in the primary is in no other layer, so a read `:in` one
/// the select names and a read in the same one a fact gives find the same:
/// nothing. What the
/// rule's `unless` reads is the primary, whichever layer is asked.
#[dialog_common::test]
async fn it_finds_no_derived_row_in_a_layer_named_or_bound() -> Result<()> {
    for (primary, beside, plain) in [("dark", "dim", 0), ("dim", "dark", 1)] {
        let mut space = space().await?;
        space
            .submit(
                r#"(concept :w/at :the app.window/at :as entity)
                   (rule (deduce (?i :o/shown ?b))
                       (?i :i/body ?b :in :memory) (unless (w:1 :w/pre "dark")))"#,
            )
            .await?;
        space
            .submit(&format!(
                r#"(assert (i:1 :i/body "body")) (assert (w:1 :w/pre "{primary}"))
                   (assert (w:1 :w/pre "{beside}" :in session:a)) (assert (w:1 :w/at session:a))"#
            ))
            .await?;
        for (read, rows) in [
            ("(i:1 :o/shown ?b)", plain),
            ("(i:1 :o/shown ?b :in session:a)", 0),
            (
                "(query (deduce (my:row :my/row* {:at ?at})) (w:1 :w/at ?at) (i:1 :o/shown ?b :in ?at))",
                0,
            ),
        ] {
            let checked = check(&space.analyzer, read);
            assert_eq!(checked.refusals().next(), None, "{read}");
            let answers = answer(&space.stack, &checked, &space.env).await;
            let mut found = 0;
            for form in answers.forms {
                found += form.answered?.len();
            }
            assert_eq!(found, rows, "{primary} in the primary: {read}");
        }
    }
    Ok(())
}

/// A layer beside the primary that holds nothing of the cell a write changes
/// costs the poll after that write nothing. Something always stands beside
/// it, a notation query's own rules on the session overlay, so what a poll
/// counts on both sides for it, every poll pays. One evaluation reads the
/// facts of the few rows alone, so it answers here, and not the join.
#[dialog_common::test]
async fn it_reads_no_more_for_a_fact_beside_that_a_write_does_not_touch() -> Result<()> {
    let rules = r#"(concept :o/row :the demo.o/row :as {:b text :k natural})
                   (rule (deduce (?i :o/row* {:k ?k :b ?b}))
        (w:1 :w/pre ?p) (?i :i/hide "h") (?i :i/key ?k) (?i :i/body ?b))"#;
    let mut read = Vec::new();
    for (layers, beside) in [
        (&[][..], None),
        (&[], Some(r#"(assert (w:9 :w/lo 1 :in :session))"#)),
        (
            &["memory:a"],
            Some(r#"(assert (w:9 :w/lo 1 :in memory:a))"#),
        ),
    ] {
        let mut space = space_with(layers).await?;
        space.submit(rules).await?;
        if let Some(fact) = beside {
            space.submit(fact).await?;
        }
        let checked = check(&space.analyzer, SELECT);
        let query = (checked.steps().iter())
            .find_map(|step| match step {
                Step::Query(query) => Some(&**query),
                _ => None,
            })
            .expect("a select");
        let mut kept = space.stack.subscription(query.select.clone()).counting();
        kept.poll(&space.env).await?;
        assert_eq!(kept.results().len(), 4);
        let before = kept.rows_read();
        space.submit(r#"(assert (w:1 :w/pre "dim"))"#).await?;
        kept.poll(&space.env).await?;
        assert_eq!(kept.results().len(), 4);
        read.push((kept.rows_read()).zip(before).map(|(now, then)| now - then));
    }
    assert_eq!(read, [Some(18); 3]);
    Ok(())
}

const GRAPH: &str = r#"
(concept :g/a :the app.graph/a :as natural)
(concept :g/p :the app.graph/p :as entity)
(concept :d/a :the app.derived/a :as natural)
(concept :d/b :the app.derived/b :as natural)
(concept :d/r :the app.derived/r :as entity)"#;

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
    let concept = "(concept :o/row :the demo.o/row :as {:v natural})
                   (rule (deduce (?x :o/row* {:v ?v})) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))";
    let derived = "(rule (deduce (?x :d/b* ?v)) (e:0 :g/a ?lo) (?x :g/a ?v) (?lo <= ?v))";
    let mut cases = Vec::new();
    let rows = [
        (concept, "(?x :o/row* ?r)"),
        (derived, "(?x :d/b* ?v)"),
        (derived, "(?x :d/b* ?v :in :memory)"),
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

/// A body reads a relation whose rule names its own layer, beside a value it
/// reads in each layer.
#[dialog_common::test]
async fn it_keeps_a_live_query_over_a_rule_that_names_its_layers() -> Result<()> {
    let pinned = "(rule (deduce (?x :d/a ?v)) (?x :g/a ?v :in memory:a))";
    let body = "(e:0 :g/a ?lo :in ?l) (?x :d/a ?v) (?lo <= ?v)";
    let greatest = format!(
        "{pinned} (concept :o/row :the demo.o/row :as {{:v any}})
                                     (rule (deduce (?x :o/row* {{:v (max ?v)}}))
                                       (e:0 :g/a ?lo :in ?l) (?x :d/a* ?v) (?lo <= ?v))"
    );
    let every = format!(
        "{pinned} (concept :o/row :the demo.o/row :as {{:v natural}})
                                  (rule (deduce (?x :o/row* {{:v ?v}})) {body})"
    );
    let through = "(rule (deduce (?x :d/r* ?y)) (?x :g/p ?y :in _))
        (rule (deduce (?x :d/b* ?v)) (?x :d/r* ?y) (?y :g/a ?v))";
    let facts = "(assert (e:0 :g/a 2 :in :session)) (assert (e:4 :g/a 3 :in memory:a))";
    let row = "(?x :o/row* ?r)";
    keeps(&[
        (&greatest, row, facts, &["(assert (e:0 :g/a 4))"]),
        (&every, row, facts, &["(assert (e:0 :g/a 4))"]),
        (
            through,
            "(?x :d/b* ?v)",
            "(assert (e:4 :g/p e:0 :in :session))",
            &["(assert (e:0 :g/a 4))", "(assert (e:0 :g/a 5))"],
        ),
    ])
    .await
}

/// A value taken from a parent (#1448), where the parent or its value is
/// written in another layer too.
#[dialog_common::test]
async fn it_keeps_a_live_query_over_a_value_taken_from_a_parent() -> Result<()> {
    let rules = "(rule (deduce (?x :d/a ?v)) (?x :g/a ?v))
        (rule (deduce (?x :d/a ?v)) (?x :g/p ?y) (?y :d/a ?v))";
    let facts = "(assert (e:0 :g/a 4)) (assert (e:1 :g/p e:0)) (assert (e:2 :g/p e:1))";
    let writes: &[&str] = &[
        "(assert (e:0 :g/a 5 :in :session))",
        "(assert (e:1 :g/a 9 :in memory:a))",
        "(assert (e:0 :g/a 6))",
        "(assert (e:3 :g/p e:2 :in :session))",
        "(retract (e:0 :g/a 5 :in :session))",
        "(retract (e:1 :g/a 9 :in memory:a))",
        "(retract (e:0 :g/a 6))",
    ];
    let mut cases: Vec<Case<'_>> = Vec::new();
    for select in [
        "(?x :d/a ?v)",
        "(?x :d/a ?v :in :session)",
        "(?x :d/a ?v :in memory:a)",
        "(?x :d/a ?v :in ?at)",
    ] {
        cases.push((rules, select, facts, writes));
    }
    keeps(&cases).await
}

/// A rule's new value takes the place of the one another rule says of a
/// relation read as one value: what read the old one no longer holds, though
/// no fact it stood on went away.
#[dialog_common::test]
async fn it_keeps_a_live_query_over_a_derived_value_another_replaces() -> Result<()> {
    let rules = "(rule (deduce (?x :d/a ?v)) (?x :g/a ?v))
        (rule (deduce (?x :d/a ?v)) (?x :g/p ?y) (?y :g/a ?v))";
    let through = format!(
        "{rules} (concept :o/row :the demo.o/row :as {{:v natural}})
                                   (rule (deduce (?y :o/row* {{:v ?v}})) (?y :g/p ?x) (?x :d/a ?v))"
    );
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
        "(query (deduce (my:row :my/row* {:y ?y :x ?x})) (?y :g/p ?x) (?x :d/a 4))",
        "(query (deduce (my:row :my/row* {:y ?y :x ?x})) (?y :g/p ?x) (?x :d/a ?v))",
        "(query (deduce (my:row :my/row* {:y ?y :x ?x})) (?y :g/p ?x) (?x :d/a ?v) (?v <= 4))",
        "(query (deduce (my:row :my/row* {:y ?y :x ?x})) (?y :g/p ?x) (unless (?x :d/a 4)))",
        "(query (deduce (my:row :my/row* {:y ?y :x ?x})) (?y :g/p ?x) (?x :d/a 4 :in memory:a))",
        "(query (deduce (my:row :my/row* {:y ?y :x ?x})) (?y :g/p ?x) (?x :d/a ?v :in ?at))",
    ] {
        cases.push((rules, select, facts, writes));
    }
    keeps(&cases).await?;
    keeps(&[(&through, "(?y :o/row* ?r)", facts, writes)]).await?;

    // The same with and without a claim of the cell in another layer.
    let rules = "(rule (deduce (?x :d/a ?lo)) (e:0 :g/a ?lo) (?x :g/p _))
        (rule (deduce (?x :d/a ?v)) (?x :g/p ?y) (?y :g/a ?v))";
    let select = "(query (deduce (my:row :my/row* {:y ?y :lo ?lo})) (?y :g/a ?lo) (?y :g/p _) (?x :d/a ?v) (?lo <= ?v))";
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
    let rules = "(rule (deduce (?x :d/a ?v)) (?x :g/a ?v :in memory:a))
        (rule (deduce (?x :d/b* ?v)) (?x :d/a ?v) (unless (?x :g/p e:1)))";
    keeps(&[(
        rules,
        "(query (deduce (my:row :my/row* {:x ?x :v ?v})) (?x :d/b* ?v) (?x :g/a ?w))",
        "(assert (e:0 :g/a 5 :g/p e:1)) (assert (e:0 :g/a 1 :in memory:a))
         (assert (e:0 :g/p e:3 :in :session))",
        &["(assert (e:0 :g/p e:4))", "(assert (e:0 :g/p e:1))"],
    )])
    .await
}

/// A relation that derives itself holds a value twice over, of the entity's
/// own fact and from the entity it points at, and one of the two goes: the
/// row stays, whichever type its claim gives a number the facts hold as
/// another (#1299).
#[dialog_common::test]
async fn it_keeps_a_live_recursion_whose_row_loses_one_of_two_supports() -> Result<()> {
    let facts = "(assert (e:4 :g/a 4)) (assert (e:3 :g/a 4)) (assert (e:4 :g/p e:3))";
    // The value it takes from the other goes, and then its own.
    let writes: &[&str] = &[
        "(assert (e:3 :g/a 0))",
        "(assert (e:3 :g/a 4))",
        "(assert (e:4 :g/a 1))",
        "(retract (e:3 :g/a 4))",
    ];
    for claim in ["natural", "integer", "any"] {
        let rules = format!(
            "(concept :d/t :the demo.d/t :as {claim})
             (rule (deduce (?x :d/t* ?v)) (?x :g/a ?v))
             (rule (deduce (?x :d/t* ?v)) (?x :g/p ?y) (?y :d/t* ?v))"
        );
        keeps(&[(&rules, "(?x :d/t* ?v)", facts, writes)]).await?;
    }
    Ok(())
}

/// A whole number written in a live query is met by the facts that are that
/// number, before a write and after it, whatever type the claim it is read
/// through gives it (#1521).
#[dialog_common::test]
async fn it_keeps_a_live_query_asked_for_a_whole_number() -> Result<()> {
    let facts = "(assert (p:0 :z/raw* 1)) (assert (p:1 :z/raw* 1.25)) (assert (p:1 :z/raw* 1.5))";
    let writes: &[&str] = &[
        "(retract (p:1 :z/raw* 1.25))",
        "(retract (p:1 :z/raw* 1.5))",
        "(retract (p:0 :z/raw* 1))",
        "(assert (p:2 :z/raw* 1.75))",
        "(assert (p:2 :z/raw* 1))",
    ];
    // A whole type refuses a fraction written where it stands.
    let (whole, each): (&[&str], &[&str]) = (&["1", "1.0"], &["1", "1.0", "1.25"]);
    for (claim, numbers) in [
        ("any", each),
        ("float", each),
        ("natural", whole),
        ("integer", whole),
    ] {
        let claims = format!(
            "(concept :z/a :the app.z/a :as {claim}) (concept :z/raw :the app.z/a :as any)"
        );
        for number in numbers {
            let select = format!("(?p :z/a* {number})");
            keeps(&[(&claims, &select, facts, writes)]).await?;
        }
    }
    Ok(())
}

/// A live query for a constant keeps its row where a value of another type is
/// written beside it, stored or concluded, and loses it to one of its own
/// type: the constant elects among the values of its type.
#[dialog_common::test]
async fn it_keeps_a_live_query_for_a_constant_beside_a_value_of_another_type() -> Result<()> {
    let claims = "(concept :z/a :the app.z/a :as any) (concept :z/b :the app.z/b :as any)
        (concept :z/r :the app.z/r :as any) (concept :z/s :the app.z/s :as any)
        (rule (deduce (?p :z/r ?v)) (?p :z/a ?v))
        (rule (deduce (?p :z/r ?v)) (?p :z/b ?v))
        (rule (deduce (?p :z/s* 1)) (?p :z/a 1))
        (rule (deduce (?p :z/s* 2)) (?p :z/r 1))";
    let writes: &[&str] = &[
        "(assert (p:0 :z/a 1))",
        "(assert (p:0 :z/a \"x\"))",
        "(assert (p:0 :z/b :k))",
        "(assert (p:0 :z/a 2.5))",
        "(assert (p:0 :z/a 1.0))",
        "(retract (p:0 :z/a \"x\"))",
        "(retract (p:0 :z/a 1))",
        "(assert (p:0 :z/b 1))",
    ];
    for select in [
        "(?p :z/a 1)",
        "(?p :z/a \"x\")",
        "(?p :z/r 1)",
        "(?p :z/r :k)",
        "(?p :z/s* ?v)",
    ] {
        keeps(&[(claims, select, "(assert (p:9 :z/a 3))", writes)]).await?;
    }
    Ok(())
}

/// A rule on a cycle is withdrawn, and a fact written, with one poll for
/// both. The search follows the rules as they stand after, and its join on
/// the state before meets the rule that was, where a read in a layer of what
/// a cycle derives is refused. The query is then read whole.
#[dialog_common::test]
async fn it_keeps_a_live_query_where_a_rule_on_a_cycle_is_withdrawn() -> Result<()> {
    let cycle = "(rule (deduce (?x :d/r* ?z)) (?x :d/r* ?y) (?y :g/p ?z))";
    let rules = "(rule (deduce (?x :d/b* ?v)) (?x :d/r* ?y) (?y :g/a ?v))
        (concept :o/row :the demo.o/row :as {:v natural :w natural :y entity})
        (rule (deduce (?x :o/row* {:y ?y :v ?v :w ?w}))
            (?x :g/a ?v) (?x :g/p ?y) (?y :d/b* ?w) (unless (?x :d/r* e:2)))";
    let mut space = space().await?;
    for document in [GRAPH, rules, "(assert (e:2 :g/p e:3))"] {
        space.submit(document).await?;
    }
    let asked = check(&space.analyzer, "(e:2 :o/row* ?r)");
    let Some(Step::Query(query)) = asked
        .steps()
        .iter()
        .find(|step| matches!(step, Step::Query(_)))
    else {
        bail!("{:?}", asked.refusals().collect::<Vec<_>>());
    };
    let concluded = check(&space.analyzer, cycle);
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

    let withdrawal = space.stack.transaction().retract(&rule.rule);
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
