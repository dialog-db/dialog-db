//! A read and the same read under `unless` part the rows: each row of the
//! premises beside them is kept by one of the two and by one alone (#1851).
//! A read under `unless` elects among values of the type its variable has from
//! the premises outside, as it does outside `unless`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::Live;
use std::collections::BTreeSet;

#[path = "support/asking.rs"]
mod asking;

#[path = "support/session.rs"]
#[allow(dead_code)]
mod session;
use session::Notebook;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;

/// The types a premise outside gives the variable.
const OUTER: [&str; 9] = [
    "text",
    "entity",
    "natural",
    "integer",
    "float",
    "boolean",
    "natural8",
    "any",
    "#[:done :b]",
];

/// The types the relation read is claimed of.
const READ: [&str; 7] = [
    "any", "text", "entity", "natural", "float", "boolean", "natural8",
];

/// Values of every kind, some equal as numbers and some near.
const VALUES: [&str; 10] = [
    "\"done\"", "\"b\"", ":done", ":b", "4", "4.0", "4.3", "-3", "300", "true",
];

fn rows(answer: Vec<String>) -> BTreeSet<String> {
    answer.into_iter().collect()
}

#[dialog_common::test]
async fn it_parts_the_rows_with_and_without_the_read() -> Result<()> {
    let (mut wrong, mut pairs) = (Vec::new(), 0);
    for outer in OUTER {
        for read in READ {
            let mut notebook = Notebook::open().await?;
            let claimed = notebook
                .submit(&format!(
                    "(concept :c/w :the up.c/v :as any) (concept :c/v :the up.c/v :as {outer})
                     (concept :a/one :the up.a/one :as any) (concept :a/two :the up.a/two :as any)
                     (concept :r/one :the up.a/held :as {read}) (concept :r/p :the up.r/p :as {read})
                     (concept :s/p :the up.r/p :as any) (concept :a/held :the up.a/held :as any)
                     (rule (deduce (?x :s/p ?v)) (?x :a/one ?v)) (rule (deduce (?x :s/p ?v)) (?x :a/two ?v))
                     (concept :o/with :the up.o/with :as any) (concept :o/without :the up.o/without :as any)
                     (concept :o/kept :the up.o/kept :as any) (concept :o/left :the up.o/left :as any)
                     (concept :c/x :the up.c/x :as entity) (concept :o/all :the up.o/all :as any)
                     (rule (deduce (?x :o/all* ?v)) (_ :c/x* ?x) (_ :c/v* ?v))
                     (rule (deduce (?x :o/with* ?v)) (_ :c/x* ?x) (_ :c/v* ?v) (?x :r/p ?v))
                     (rule (deduce (?x :o/without* ?v)) (_ :c/x* ?x) (_ :c/v* ?v) (unless (?x :r/p ?v)))
                     (rule (deduce (?x :o/kept* ?v)) (_ :c/x* ?x) (_ :c/v* ?v) (?x :r/one ?v))
                     (rule (deduce (?x :o/left* ?v)) (_ :c/x* ?x) (_ :c/v* ?v) (unless (?x :r/one ?v)))"
                ))
                .await;
            // A read of another type than the premise beside it is refused:
            // no value is both.
            match claimed {
                Err(refused) if format!("{refused:#}").contains("no value is both") => continue,
                Err(refused) => {
                    wrong.push(format!("{outer} beside {read}: {refused:#}"));
                    continue;
                }
                Ok(_) => {}
            };
            pairs += 1;
            for (at, value) in VALUES.iter().enumerate() {
                notebook
                    .submit(&format!("(assert (c:{at} :c/w* {value}))"))
                    .await?;
            }
            let mut writes = String::new();
            for (a, older) in VALUES.iter().enumerate() {
                for b in 0..VALUES.len() {
                    let x = format!("x:{a}-{b}");
                    writes += &format!("(assert (c:1 :c/x* {x})) (assert ({x} :a/one {older}))");
                    writes += &format!("(assert ({x} :a/held* {older}))");
                }
            }
            notebook.submit(&writes).await?;
            let mut writes = String::new();
            for a in 0..VALUES.len() {
                for (b, newer) in VALUES.iter().enumerate() {
                    writes += &format!("(assert (x:{a}-{b} :a/two {newer}))");
                    writes += &format!("(assert (x:{a}-{b} :a/held* {newer}))");
                }
            }
            notebook.submit(&writes).await?;
            // The rows of the premises beside the read, with no read.
            let all = notebook.submit("(?x :o/all* ?v)").await?.0;
            let all = rows(all.iter().map(|row| row.replace(".0)", ")")).collect());
            for (what, holds, fails, read_as) in [
                ("derived", ":o/with*", ":o/without*", ":r/p"),
                ("stored", ":o/kept*", ":o/left*", ":r/one"),
            ] {
                let mut said = Vec::new();
                for relation in [holds, fails] {
                    let ask = format!("(?x {relation} ?v)");
                    let answer = notebook.submit(&ask).await?.0.into_iter();
                    said.push(rows(
                        answer
                            .map(|row| row.replace(relation, ":o/all*").replace(".0)", ")"))
                            .collect(),
                    ));
                }
                let both: Vec<_> = said[0].intersection(&said[1]).cloned().collect();
                let whole: BTreeSet<_> = said[0].union(&said[1]).cloned().collect();
                let neither: Vec<_> = all.difference(&whole).cloned().collect();
                if !both.is_empty() || whole != all {
                    wrong.push(format!(
                        "{outer} beside {read}, {what}: {} in all, both {both:?}, neither {neither:?}",
                        all.len()
                    ));
                }
                // The same read in a select, of one value of `?v` at a time.
                for (at, value) in VALUES.iter().enumerate() {
                    let ask = format!(
                        "(query (deduce (my:row :my/row* [?x])) (c:1 :c/x* ?x) (c:{at} :c/v* ?v)"
                    );
                    let mut counts = Vec::new();
                    for more in [
                        String::new(),
                        format!("(?x {read_as} ?v)"),
                        format!("(unless (?x {read_as} ?v))"),
                    ] {
                        counts.push(notebook.submit(&format!("{ask} {more})")).await?.0.len());
                    }
                    if counts[1] + counts[2] != counts[0] {
                        wrong.push(format!(
                            "{outer} beside {read}, {what}, a select of {value}: in all, with, without {counts:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(pairs > 30, "{pairs} pairs of types");
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A read of `:k/p` that elects across every layer, as a rule stored before
/// `:in _` read any layer has it.
const ELECTED: &str = "(_ claim-one {:the :up.k/w :of ?x :is ?v})";

/// What stands beside the read of `:k/p` here: a stored relation and one a
/// rule derives; each holds an older text and a newer
/// value of another type for `x:*`, the text alone for `y:*`, and another text
/// for `z:*`.
const KEPT: &str =
    "(concept :c/label :the up.c/label :as text) (concept :c/x :the up.c/x :as entity)
    (concept :k/w :the up.k/w :as any) (concept :k/p :the up.k/w :as any)
    (concept :k/d :the up.k/d :as any) (concept :k/one :the up.k/one :as any)
    (concept :k/two :the up.k/two :as any)
    (rule (deduce (?x :k/d ?v)) (?x :k/one ?v)) (rule (deduce (?x :k/d ?v)) (?x :k/two ?v))
    (concept :o/v :the up.o/v :as text) (concept :g/poke :the up.g/poke :as {:node entity})";

/// A premise and its `unless` part the rows of a few subjects and of many, in
/// a select, a live one, a rule, an effect and an `induce`, from one layer and
/// from every layer.
#[dialog_common::test]
async fn it_parts_them_in_every_form_over_few_rows_and_many() -> Result<()> {
    let mut wrong = Vec::new();
    for count in [2, 20] {
        for newer in ["", " :in :session"] {
            for read in ["(?x :k/p ?v)", "(?x :k/d ?v)", ELECTED] {
                let beside = "(_ :c/x* ?x) (_ :c/label* ?v)";
                for (absent, form) in [
                    (false, read.to_string()),
                    (true, format!("(unless {read})")),
                ] {
                    let mut said: Vec<(String, usize)> = Vec::new();
                    for (what, rule) in [
                        (
                            "rule",
                            format!("(rule (deduce (?x :o/v* \"kept\")) {beside} {form})"),
                        ),
                        (
                            "induce",
                            format!(
                                "(induce {{:when #{{(_ :g/poke! {{:node _}}) {beside} {form}}} \
                                 :assert #{{(?x :o/v* \"kept\")}}}})"
                            ),
                        ),
                        (
                            "effect",
                            format!(
                                "(rule (_ :g/poke! {{:node _}}) @name :up.e/go {beside} {form} \
                                 (assert (?x :o/v* \"kept\")))"
                            ),
                        ),
                        ("live", String::new()),
                    ] {
                        let mut notebook = Notebook::open().await?;
                        notebook.submit(&format!("{KEPT} {rule}")).await?;
                        let live = format!(
                            "(query (deduce (my:row :my/row* [?x])) (c:1 :c/x* ?x) (c:1 :c/label* ?v) {form})"
                        );
                        let query = notebook.select(&live)?;
                        let mut standing = Live::new(notebook.branch.clone()).standing(&query)?;
                        standing.poll(&notebook.operator).await?;
                        let mut older = String::from("(assert (c:1 :c/label* \"done\"))");
                        let mut newest = String::new();
                        for at in 0..count {
                            older += &format!(
                                "(assert (c:1 :c/x* x:{at})) (assert (x:{at} :k/w* \"done\")) (assert (x:{at} :k/one \"done\"))
                                 (assert (c:1 :c/x* y:{at})) (assert (y:{at} :k/w* \"done\")) (assert (y:{at} :k/one \"done\"))
                                 (assert (c:1 :c/x* z:{at})) (assert (z:{at} :k/w* \"b\")) (assert (z:{at} :k/one \"b\"))"
                            );
                            newest += &format!(
                                "(assert (x:{at} :k/w* :done{newer})) (assert (x:{at} :k/two :done))"
                            );
                        }
                        notebook.submit(&older).await?;
                        let mut answers = standing.poll(&notebook.operator).await?;
                        notebook.submit(&newest).await?;
                        if let Some(more) = standing.poll(&notebook.operator).await? {
                            answers = Some(more);
                        }
                        let live = answers.map_or(0, |answers| answers.len());
                        if what == "live" {
                            said.push((what.into(), live));
                            continue;
                        }
                        notebook.submit("(:g/poke! {:node x:0})").await?;
                        let held = notebook.submit("(?x :o/v* ?v)").await?.0;
                        said.push((what.into(), held.len()));
                    }
                    // `x` and `y` hold the text of the label, and `z` does not.
                    let whole = if absent { count } else { 2 * count };
                    for (what, rows) in said {
                        if rows != whole {
                            wrong.push(format!(
                                "{count} rows, newer{newer}, {what}, {form}: {rows} of {whole}"
                            ));
                        }
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// So does a read that takes a list or a record apart, over fifteen rows, each
/// asked by itself, and over sixteen and more, asked at once, on a replica that
/// holds every block and on one that holds none, also where the newer value is
/// a list or a record of the same shape. A query takes none apart under
/// `unless`, as a rule does not, so a rule does and the `unless` reads that.
#[dialog_common::test]
async fn it_parts_the_rows_of_a_list_and_a_record_over_few_rows_and_many() -> Result<()> {
    let mut wrong = Vec::new();
    for (value, newest, pattern) in [
        ("\"done\"", ":done", "?v"),
        ("[1 \"done\"]", ":done", "[1 ?v]"),
        ("{:v \"done\"}", ":done", "{:v ?v}"),
        ("[1 \"done\"]", "[1 :done]", "[1 ?v]"),
        ("[1 \"done\" 3]", "[1 4 3]", "[1 ?v _]"),
        ("{:v \"done\"}", "{:v :done}", "{:v ?v}"),
        ("{:v \"done\"}", "{:v [2]}", "{:v ?v}"),
    ] {
        for count in [15, 16, 40] {
            let origin = Origin::new().await?;
            let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
            author.submit(KEPT).await?;
            let mut asked = Vec::new();
            let mut defined = KEPT.to_string();
            for relation in [":k/p", ":k/d"] {
                let form = format!("(?x {relation} {pattern})");
                // A list or a record written over another replaces it, so the
                // stored relation holds the newer alone.
                let holds = match relation == ":k/p" && newest != ":done" {
                    true => 0,
                    false => count,
                };
                // A rule reads a value of any type where it says none, and the
                // label beside the read in the query is a text.
                let typed = form.replace("?v", "(text ?v)");
                let (rule, unless) = asking::unless(&typed, &["?x", "?v"]);
                author.submit(&rule).await?;
                defined += &rule;
                for (form, whole) in [(form, holds), (unless, count - holds)] {
                    let ask = format!(
                        "(query (deduce (my:row :my/row* [?x])) (c:1 :c/x* ?x) (c:1 :c/label* ?v) {form})"
                    );
                    let query = author.select(&ask)?;
                    let standing = Live::new(author.branch.clone()).standing(&query)?;
                    asked.push((ask, whole, standing));
                }
            }
            let mut older = String::from("(assert (c:1 :c/label* \"done\"))");
            let mut newer = String::new();
            for at in 0..count {
                older += &format!(
                    "(assert (c:1 :c/x* x:{at})) (assert (x:{at} :k/w {value})) (assert (x:{at} :k/one {value}))"
                );
                newer +=
                    &format!("(assert (x:{at} :k/w {newest})) (assert (x:{at} :k/two {newest}))");
            }
            author.submit(&older).await?;
            author.submit(&newer).await?;
            for (ask, whole, mut standing) in asked {
                let live = standing.poll(&author.operator).await?;
                let live = live.map_or(0, |answers| answers.len());
                let all = author.submit(&ask).await?.0.len();
                let (reader, branch) = origin.replica().await?;
                let mut reader = Notebook::on(reader, branch)?;
                reader.reopen(&[&defined])?;
                let none = reader.submit(&ask).await?.0.len();
                let read = reader.submit(&ask).await?.0.len();
                if [live, all, none, read] != [whole; 4] {
                    wrong.push(format!(
                        "{count} rows, newer {newest}, {ask}: live {live}, holding all {all}, none {none}, \
                         what it read {read}, of {whole}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
