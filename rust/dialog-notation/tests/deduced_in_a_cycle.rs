//! A rule of a cycle may read a relation of that cycle for what rules deduced
//! alone, `:deduced true`: a fact somebody stored under the relation is then in
//! no answer of such a read, from inside the cycle or outside it, and leads to
//! none (#2331). What a read asks of each fact it reads, whether it was deduced
//! among it, stays refused in a cycle (`asked_of_a_cycle.rs`).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Query;
use dialog_query::ConceptConclusion;
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// `t:1` is in `t:2`, that in `t:3`, and that in `t:4`.
const TREE: &str =
    "(concept :t/parent :the app.t/parent :as entity) (concept :t/within :the app.t/within :as entity)
(concept :t/out :the app.t/out :as entity) (concept :t/every :the app.t/every :as entity)
(concept :rule/error :the dialog.rule/error :as text)
(assert (t:1 :t/parent t:2)) (assert (t:2 :t/parent t:3)) (assert (t:3 :t/parent t:4))";
const FIRST: &str = "(rule (deduce (?t :t/within* ?p)) (?t :t/parent ?p))";
/// The circle, reading what was deduced alone.
const FURTHER: &str = "(rule (deduce (?t :t/within* ?a)) (?t :t/parent ?p)
  (_ claim-many {:the :app.t/within :of ?p :is ?a :deduced true}))";
/// The circle reading all there is, too.
const ALL: &str = "(rule (deduce (?t :t/every* ?a)) (?t :t/within* ?a))
(rule (deduce (?t :t/every* ?a)) (?t :t/parent ?p) (?p :t/every* ?a))";
/// What was deduced, read from outside.
const OUTSIDE: &str = "(rule (deduce (?t :t/out* ?a))
  (_ claim-many {:the :app.t/within :of ?t :is ?a :deduced true}))";
const OUT: &str = "(select (?t :t/out* ?a))";
const WITHIN: &str = "(select (?t :t/within* ?a))";
const ERRORS: &str = "(select (?r :rule/error* ?v))";

/// What the rules deduce of `TREE`, whatever is stored.
const PATHS: [(&str, &str); 6] = [
    ("t:1", "t:2"),
    ("t:1", "t:3"),
    ("t:1", "t:4"),
    ("t:2", "t:3"),
    ("t:2", "t:4"),
    ("t:3", "t:4"),
];

/// `pairs` as rows of `relation`, in order and each once.
fn rows(relation: &str, pairs: &[(&str, &str)]) -> Vec<String> {
    let mut rows: Vec<String> = pairs
        .iter()
        .map(|(of, is)| format!("({of} :t/{relation}* {is})"))
        .collect();
    rows.sort();
    rows.dedup();
    rows
}

/// The facts stored under the relation of the circle: one at each place in it,
/// at none, one that is deduced too, and one of a thing no rule says a word of.
const STORED: [&[(&str, &str)]; 8] = [
    &[],
    &[("t:1", "t:9")],
    &[("t:2", "t:9")],
    &[("t:3", "t:9")],
    &[("t:4", "t:9")],
    &[("t:2", "t:3")],
    &[("t:7", "t:9")],
    &[
        ("t:1", "t:3"),
        ("t:2", "t:9"),
        ("t:3", "t:9"),
        ("t:4", "t:9"),
    ],
];

/// A stored fact is found where it is, by a read of all there is, and leads to
/// nothing.
#[dialog_common::test]
async fn it_reads_what_was_deduced_alone_in_its_own_circle() -> Result<()> {
    for stored in STORED {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{TREE} {FIRST} {FURTHER} {OUTSIDE}"))
            .await?;
        for (of, is) in stored {
            notebook
                .submit(&format!("(assert ({of} :t/within* {is}))"))
                .await?;
        }
        assert_eq!(
            notebook.submit(OUT).await?.0,
            rows("out", &PATHS),
            "{stored:?}"
        );
        let all = [&PATHS[..], stored].concat();
        assert_eq!(
            notebook.submit(WITHIN).await?.0,
            rows("within", &all),
            "{stored:?}"
        );
        // One thing, and one value.
        for (of, is) in [("t:2", "t:9"), ("t:2", "t:3"), ("t:3", "t:9")] {
            let found = PATHS.contains(&(of, is));
            let asked = format!("(select ({of} :t/out* {is}))");
            let expected = if found {
                rows("out", &[(of, is)])
            } else {
                Vec::new()
            };
            assert_eq!(
                notebook.submit(&asked).await?.0,
                expected,
                "{stored:?} {asked}"
            );
        }
        assert_eq!(notebook.submit(ERRORS).await?.0, Vec::<String>::new());
    }
    Ok(())
}

/// A relation whose circle is read both ways at once: a read of all there is
/// goes on from what is stored, and one of deduced facts does not.
#[dialog_common::test]
async fn it_tells_the_two_reads_of_one_circle_apart() -> Result<()> {
    // `within` closes over what it deduced, and, over the links, over all.
    let links = "(concept :t/link :the app.t/link :as entity) (assert (t:0 :t/link t:3))
(rule (deduce (?t :t/within* ?a)) (?t :t/link ?p) (?p :t/within* ?a))";
    let mut wrong = Vec::new();
    for rules in [[FURTHER, links], [links, FURTHER]] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "{TREE} {FIRST} {} {} {OUTSIDE} {ALL}",
                rules[0], rules[1]
            ))
            .await?;
        notebook.submit("(assert (t:3 :t/within* t:9))").await?;
        // By the link `t:0` is in what `t:3` is in, stored or not.
        let deduced = [&PATHS[..], &[("t:0", "t:4"), ("t:0", "t:9")]].concat();
        let all = [&deduced[..], &[("t:3", "t:9")]].concat();
        // Beside it, every thing over `t:3`.
        let every = [&all[..], &[("t:2", "t:9"), ("t:1", "t:9")]].concat();
        for (ask, expected) in [
            (OUT, rows("out", &deduced)),
            (WITHIN, rows("within", &all)),
            ("(select (?t :t/every* ?a))", rows("every", &every)),
        ] {
            let found = notebook.submit(ask).await?.0;
            if found != expected {
                wrong.push(format!("{ask}: {found:?}, not {expected:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Two rules that close the circle once pulled together are both in force, and
/// so are two a peer sent whole. A fact stored on the other replica leads to
/// nothing here.
#[dialog_common::test]
async fn it_keeps_both_rules_after_a_pull() -> Result<()> {
    let through = "(rule (deduce (?t :t/within* ?a)) (?t :t/parent ?p) (?p :t/via* ?a))";
    let via = "(rule (deduce (?t :t/via* ?a))
      (_ claim-many {:the :app.t/within :of ?t :is ?a :deduced true}))";
    let named = "(concept :t/via :the app.t/via :as entity)";
    let whole = format!("{through} {via}");
    for (ours, theirs) in [(through, via), (via, through), ("", &whole)] {
        let (mut here, mut there) = Notebook::open_two().await?;
        here.submit(&format!("{TREE} {named} {FIRST} {OUTSIDE} {ours}"))
            .await?;
        there
            .submit(&format!(
                "{TREE} {named} {theirs} (assert (t:3 :t/within* t:9))"
            ))
            .await?;
        here.branch
            .set_upstream(&there.branch)
            .perform(&here.operator)
            .await?;
        here.branch
            .pull(Download::MinimalRanges)
            .perform(&here.operator)
            .await?;
        assert_eq!(here.submit(OUT).await?.0, rows("out", &PATHS));
        let all = [&PATHS[..], &[("t:3", "t:9")]].concat();
        assert_eq!(here.submit(WITHIN).await?.0, rows("within", &all));
        assert_eq!(here.submit(ERRORS).await?.0, Vec::<String>::new());
    }
    Ok(())
}

/// Two rules that differ in `:deduced true` alone, their conclusion the same,
/// answer each by its own on one branch that has answered the other: neither
/// is given what was kept for the other, asked or live, in either order.
#[dialog_common::test]
async fn it_keeps_the_two_reads_of_a_relation_apart_on_one_branch() -> Result<()> {
    let plain = OUTSIDE.replace(" :deduced true", "");
    let all = [&PATHS[..], &[("t:3", "t:9")]].concat();
    let plain = (plain.as_str(), rows("out", &all));
    let alone = (OUTSIDE, rows("out", &PATHS));
    for circle in ["", FURTHER] {
        for order in [[&plain, &alone, &plain], [&alone, &plain, &alone]] {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(&format!(
                    "{TREE} (concept :rule/derives :the dialog.rule/derives :as entity) {FIRST} {circle}
(assert (t:3 :t/within* t:9))"
                ))
                .await?;
            let query = notebook.select(OUT)?;
            let mut live = notebook.branch.subscribe(query.select.clone());
            live.poll(&notebook.operator).await?;
            for (rule, expected) in order {
                // Off the circle only the first step is deduced.
                let expected: Vec<String> = match circle {
                    "" => {
                        let steps = ["(t:1 :t/out* t:2)", "(t:2 :t/out* t:3)", "(t:3 :t/out* t:"];
                        let near = |row: &&String| steps.iter().any(|step| row.starts_with(step));
                        expected.iter().filter(near).cloned().collect()
                    }
                    _ => expected.clone(),
                };
                notebook.submit(rule).await?;
                for _ in 0..2 {
                    assert_eq!(notebook.submit(OUT).await?.0, expected, "{circle} {rule}");
                }
                live.poll(&notebook.operator).await?;
                assert_eq!(
                    said(&query, live.results())?,
                    said_anew(&notebook, &query).await?,
                    "{circle} {rule}"
                );
                assert_eq!(live.results().len(), expected.len(), "{circle} {rule}");
                let derives = notebook.submit("(select (?r :rule/derives* ?on))").await?.0;
                let row = derives.iter().find(|row| row.contains("on:app.t/out"));
                let entity = row.and_then(|row| row.trim_start_matches('(').split(' ').next());
                let entity = entity.expect("the rule is found by what it derives");
                notebook.submit(&format!("(uninstall {entity})")).await?;
                assert_eq!(notebook.submit(OUT).await?.0, Vec::<String>::new());
                live.poll(&notebook.operator).await?;
                assert_eq!(live.results().len(), 0, "{circle} {rule}");
            }
        }
    }
    Ok(())
}

/// What `query` answers on the branch as one asked anew.
async fn said_anew(notebook: &Notebook, query: &Query) -> Result<Vec<String>> {
    let mut fresh = notebook.branch.subscribe(query.select.clone());
    fresh.poll(&notebook.operator).await?;
    said(query, fresh.results())
}

fn said(query: &Query, rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let said = rows.iter().map(|row| Ok(query.row(row)?.to_string()));
    let mut said = said.collect::<Result<Vec<_>>>()?;
    said.sort();
    Ok(said)
}

/// A live query answers as one asked anew after every write, and a fact stored
/// under a relation read for what was deduced alone moves nothing in it.
#[dialog_common::test]
async fn it_follows_what_was_deduced_and_not_what_is_stored() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{TREE} {FIRST} {FURTHER} {OUTSIDE} {ALL}"))
        .await?;
    let asks = [
        OUT,
        WITHIN,
        "(select (?t :t/every* ?a))",
        "(select (t:1 :t/out* ?a))",
    ];
    let mut kept = Vec::new();
    for ask in asks {
        let query = notebook.select(ask)?;
        let mut live = notebook.branch.subscribe(query.select.clone());
        live.poll(&notebook.operator).await?;
        kept.push((query, live));
    }
    let writes = [
        ("(assert (t:3 :t/within* t:9))", true),
        ("(assert (t:2 :t/within* t:3))", true),
        ("(assert (t:4 :t/parent t:5))", false),
        ("(retract (t:3 :t/within* t:9))", true),
        ("(assert (t:5 :t/within* t:8))", true),
        ("(retract (t:2 :t/parent t:3))", false),
        ("(retract (t:2 :t/within* t:3))", true),
        ("(assert (t:2 :t/parent t:3))", false),
    ];
    for (write, stored) in writes {
        notebook.submit(write).await?;
        for (ask, (query, live)) in asks.iter().zip(&mut kept) {
            let read = (live.recomputes(), live.maintenances());
            let moved = live.poll(&notebook.operator).await?;
            let mut fresh = notebook.branch.subscribe(query.select.clone());
            fresh.poll(&notebook.operator).await?;
            let asked_anew = said(query, fresh.results())?;
            assert_eq!(
                said(query, live.results())?,
                asked_anew,
                "{ask} after {write}"
            );
            if stored && ask.contains("t/out") {
                assert!(moved.is_none(), "{ask} after {write}");
                assert_eq!(
                    (live.recomputes(), live.maintenances()),
                    read,
                    "{ask} after {write}"
                );
            }
        }
    }
    Ok(())
}

/// What reads the rules' values alone answers as if nothing were stored: an
/// optional read, a fold, a pick and an absence, on a circle and off it.
#[dialog_common::test]
async fn it_folds_picks_and_misses_what_was_deduced_alone() -> Result<()> {
    let base = "(concept :v/from :the app.v/from :as integer) (concept :v/n :the app.v/n :as integer)
(concept :v/up :the app.v/up :as entity) (concept :v/is :the app.v/is :as text)
(concept :o/max :the app.o/max :as integer) (concept :o/count :the app.o/count :as natural)
(concept :o/each :the app.o/each :as {:all any})
(concept :o/none :the app.o/none :as text) (concept :o/some :the app.o/some :as integer)
(assert (v:1 :v/is \"one\")) (assert (v:2 :v/is \"two\")) (assert (v:1 :v/from* 1)) (assert (v:1 :v/from* 2))
(rule (deduce (?x :v/n* ?n)) (?x :v/from* ?n))";
    let read = "(_ claim-many {:the :app.v/n :of ?x :is ?n :deduced true})";
    let none = read.replace("?n", "_");
    let optional = read.replace("?n", "(option ?n)");
    let reads = format!(
        "(rule (deduce (?x :o/max (max ?n))) {read})
(rule (deduce (?x :o/count (count ?n))) {read})
(rule (deduce (?x :o/each {{:all (distinct ?n)}})) (?x :v/from* _) {read})
(rule (deduce (?x :o/none ?s)) (?x :v/is ?s) (unless {none}))
(rule (deduce (?x :o/some* ?v)) (?x :v/is _) {optional} ({{:source ?n :fallback 0}} coalesce ?v))"
    );
    let circle = "(rule (deduce (?x :v/n* ?n)) (?x :v/up ?y)
  (_ claim-many {:the :app.v/n :of ?y :is ?n :deduced true}))";
    for closes in ["", circle] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{base} {closes} {reads}")).await?;
        // What it answers while nothing is stored.
        let mut distinct = None;
        for step in [
            "",
            "(assert (v:1 :v/n* 99))",
            "(assert (v:2 :v/n* 99))",
            "(assert (v:1 :v/n* 1))",
        ] {
            notebook.submit(step).await?;
            for (ask, expected) in [
                ("(select (?x :o/max ?n))", "(v:1 :o/max 2)"),
                ("(select (?x :o/count ?n))", "(v:1 :o/count 2)"),
                ("(select (?x :o/none ?s))", "(v:2 :o/none \"two\")"),
            ] {
                assert_eq!(notebook.submit(ask).await?.0, [expected], "{closes} {step}");
            }
            let each = notebook.submit("(select (?x :o/each ?n))").await?.0;
            let first = distinct.get_or_insert_with(|| each.clone());
            assert_eq!((each.len(), &each), (1, &*first), "{closes} {step}");
            // One with no deduced value has the fallback, stored or not.
            assert_eq!(
                notebook.submit("(select (?x :o/some* ?n))").await?.0,
                ["(v:1 :o/some* 1)", "(v:1 :o/some* 2)", "(v:2 :o/some* 0)"],
                "{closes} {step}"
            );
        }
    }
    Ok(())
}
