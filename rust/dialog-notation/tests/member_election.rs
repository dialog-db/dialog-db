//! A read of a relation of one value elects among the values its type
//! reads, for a member of a record as for a plain value (#1310).
//!
//! The table of specification 002, "The values a reader gets", runs on the
//! volatile provider and, natively, on the filesystem one; in the browser a
//! peer is kept in IndexedDB, and the volatile case covers the web.

use std::collections::BTreeSet;

use anyhow::{Context, Result};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Step};
use dialog_repository::Download;

#[path = "support/filesystem.rs"]
#[cfg(not(target_arch = "wasm32"))]
mod filesystem;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A reader: its name, the value it reads, the premise beside it, and
/// what it answers of `:done` and `"done"`, `None` for the winner.
const READERS: [(&str, &str, &str, Option<&str>); 6] = [
    ("generic", "?v", "", None),
    ("text", "(text ?v)", "", Some("\"done\"")),
    ("beside", "?v", "(_ :c/label* ?v)", Some("\"done\"")),
    ("keyword", "(keyword ?v)", "", Some(":done")),
    ("entity", "(entity ?v)", "", Some(":done")),
    ("integer", "(integer ?v)", "", Some("")),
];

const CLAIMS: &str = r#"
    (concept :c/k :the xyz.c/k :as keyword)
    (concept :c/any :the xyz.c/any :as any)
    (concept :c/label :the xyz.c/label :as text)
    (concept :c/go :the xyz.c/go :as text)
    (assert (c:9 :c/label* "done"))"#;

/// `value` as `:k/p` holds it: plain, or the member `:m` of a record.
fn held(member: bool, value: &str) -> String {
    match member {
        true => format!("{{:m {value}}}"),
        false => value.to_string(),
    }
}

/// Merges what `$there` holds into `$here`.
macro_rules! pull {
    ($here:expr, $there:expr) => {
        $here
            .branch
            .set_upstream(&$there.branch)
            .perform(&$here.operator)
            .await?;
        $here
            .branch
            .pull(Download::MinimalRanges)
            .perform(&$here.operator)
            .await?;
    };
}

/// Gives `c:1` the values `:done` and `"done"` of `:k/p`: derived by two
/// definitions `here`, or written on the two branches, which the caller
/// merges. The value written last wins of the derived ones.
async fn write<E: Writer>(
    here: &mut Notebook<E>,
    there: &mut Notebook<E>,
    member: bool,
    derived: bool,
    keyword_first: bool,
) -> Result<()> {
    here.submit(CLAIMS).await?;
    let values = match keyword_first {
        true => [":done", "\"done\""],
        false => ["\"done\"", ":done"],
    };
    let claim = format!("(concept :k/p :the app.k/p :as {})", held(member, "any"));
    if derived {
        here.submit(&claim).await?;
        for from in [":c/k", ":c/any"] {
            let head = held(member, "?v");
            here.submit(&format!("(rule (deduce (?x :k/p {head})) (?x {from} ?v))"))
                .await?;
        }
        for value in values {
            let to = if value == ":done" { ":c/k" } else { ":c/any" };
            here.submit(&format!("(assert (c:1 {to} {value}))")).await?;
        }
        return Ok(());
    }
    for (notebook, value) in [here, there].into_iter().zip(values) {
        notebook.submit(&claim).await?;
        let fact = format!("(assert (c:1 :k/p {}))", held(member, value));
        notebook.submit(&fact).await?;
    }
    Ok(())
}

/// What `form` answers, or what refuses it.
async fn said<E: Writer>(notebook: &mut Notebook<E>, form: &str) -> String {
    match notebook.submit(form).await {
        Ok((rows, _)) => rows.join(" "),
        Err(error) => format!("refused: {error:#}"),
    }
}

/// The value a reader of no type gets: the winner of all of them.
async fn winner<E: Writer>(notebook: &mut Notebook<E>) -> &'static str {
    match said(notebook, "(select (?x :k/p ?r))")
        .await
        .contains(":done")
    {
        true => ":done",
        false => "\"done\"",
    }
}

/// Asks each reader in a select, a rule and an effect that a commit wakes,
/// and gives what differs from the table.
async fn unlike_the_table<E: Writer>(
    notebook: &mut Notebook<E>,
    member: bool,
    winner: &str,
) -> Result<Vec<String>> {
    let mut unlike = Vec::new();
    for (name, value, beside, wanted) in READERS {
        let wanted = wanted.unwrap_or(winner);
        let read = format!("(?x :k/p {}) {beside}", held(member, value));
        let row = |relation: &str, value: &str| match wanted {
            "" => String::new(),
            _ => format!("(c:1 {relation} {value})"),
        };
        notebook
            .submit(&format!(
                "(concept :out/{name} :the xyz.out/{name} :as any)
                 (concept :eff/{name} :the xyz.eff/{name} :as any)"
            ))
            .await?;
        let asked = said(notebook, &format!("(select {read})")).await;
        // The premise beside it answers its own row too.
        let asked = asked.replace("(c:9 :c/label* \"done\")", "");
        let expected = row(":k/p", &held(member, wanted));
        let mut cells = vec![("select", asked.trim().to_string(), expected)];

        let rule = format!("(rule (deduce (?x :out/{name}* ?v)) {read})");
        let refused = said(notebook, &rule).await;
        let answered = said(notebook, &format!("(select (?x :out/{name}* ?v))")).await;
        cells.push((
            "rule",
            refused + &answered,
            row(&format!(":out/{name}*"), wanted),
        ));

        let effect = format!(
            "(rule (_ :c/go! \"{name}\") {read} @name :app.elect/{name}
               (assert (?x :eff/{name}* ?v)))"
        );
        let refused = said(notebook, &effect).await;
        let go = format!("(assert (c:8 :c/go! \"{name}\"))");
        notebook.submit(&go).await?;
        let written = said(notebook, &format!("(select (?x :eff/{name}* ?v))")).await;
        cells.push((
            "wake",
            refused + &written,
            row(&format!(":eff/{name}*"), wanted),
        ));

        for (how, answered, expected) in cells {
            if answered != expected {
                unlike.push(format!(
                    "member {member}, {winner} wins, {name}, {how}: {answered:?}, not {expected:?}"
                ));
            }
        }
    }
    Ok(unlike)
}

/// Which of two merged values wins is the merge's to say, and differs from
/// run to run: so many pairs are merged that each has won.
const TURNS: usize = 40;

#[dialog_common::test]
async fn it_elects_among_the_values_a_readers_type_reads() -> Result<()> {
    let mut unlike = Vec::new();
    for member in [false, true] {
        for derived in [false, true] {
            let mut won = BTreeSet::new();
            for turn in 0..TURNS {
                let (mut here, mut there) = Notebook::open_two().await?;
                write(&mut here, &mut there, member, derived, turn % 2 == 0).await?;
                if !derived {
                    pull!(here, there);
                }
                let winner = winner(&mut here).await;
                if won.insert(winner) {
                    unlike.extend(unlike_the_table(&mut here, member, winner).await?);
                }
                if won.len() == 2 {
                    break;
                }
            }
            assert_eq!(won.len(), 2, "each value won, derived {derived}");
        }
    }
    assert!(unlike.is_empty(), "{}", unlike.join("\n"));
    Ok(())
}

/// The same on the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_by_the_type_of_a_member_on_the_filesystem() -> Result<()> {
    let mut unlike = Vec::new();
    for derived in [false, true] {
        let mut won = BTreeSet::new();
        for turn in 0..TURNS {
            let root = tempfile::tempdir()?;
            let (operator, branches) =
                filesystem::branches(root.path(), &["main", "other"]).await?;
            let mut opened = branches
                .into_iter()
                .map(|branch| Notebook::on(operator.clone(), branch));
            let mut here = opened.next().context("two branches")??;
            let mut there = opened.next().context("two branches")??;
            write(&mut here, &mut there, true, derived, turn % 2 == 0).await?;
            if !derived {
                pull!(here, there);
            }
            let winner = winner(&mut here).await;
            if won.insert(winner) {
                unlike.extend(unlike_the_table(&mut here, true, winner).await?);
            }
            if won.len() == 2 {
                break;
            }
        }
        assert_eq!(won.len(), 2, "each value won, derived {derived}");
    }
    assert!(unlike.is_empty(), "{}", unlike.join("\n"));
    Ok(())
}

/// The type of a member counts as the type of a plain value does: each of
/// these forms that reads by a type answers of `{:m value}` what it answers
/// of `value`. One that writes the value out is asked of both and compared
/// in neither: `written_constants.rs` says what it answers of a plain value. `R` is
/// the relation read, and `<…>` the value, plain or a member. Read are the
/// relation itself, relations whose one definition reads it, and one that a
/// rule also concludes from itself.
#[dialog_common::test]
async fn it_answers_of_a_member_what_it_answers_of_a_plain_value() -> Result<()> {
    const READS: [&str; 16] = [
        "(?x R <(text ?v)>)",
        "(?x R <(keyword ?v)>)",
        "(?x R <(any ?v)>)",
        "(?x R <([:done] ?v)>)",
        "(?x R <([:other] ?v)>)",
        "(?x R <\"done\">)",
        "(?x R <:done>)",
        "(?x R <\"other\">)",
        "(?x R <?v>) (?v = \"done\")",
        "(?x R <?v>) (?v = :done)",
        "(?y :c/label* ?v) (?x R <?v>)",
        "(?x R <?v>) (?v > \"a\")",
        "(?x R <?v>) (?x R <(text ?w)>)",
        "(?x R <(text ?v)>) (?x R <(keyword ?w)>)",
        "(?x :c/it* 1) (unless (?x R <(text _)>))",
        "(?x :c/it* 1) (unless (?x R <:done>))",
    ];
    let mut unlike = Vec::new();
    for derived in [false, true] {
        let mut won = BTreeSet::new();
        for turn in 0..2 * TURNS {
            let mut asked = Vec::new();
            for member in [false, true] {
                let (mut here, mut there) = Notebook::open_two().await?;
                write(&mut here, &mut there, member, derived, turn % 2 == 0).await?;
                if !derived {
                    pull!(here, there);
                }
                asked.push((winner(&mut here).await, here));
            }
            let won_both = asked[0].0;
            if won_both != asked[1].0 || !won.insert(won_both) {
                continue;
            }
            let mut answers = Vec::new();
            for (member, (_, mut notebook)) in [false, true].into_iter().zip(asked) {
                let value = held(member, "?v");
                let any = held(member, "any");
                notebook
                    .submit(&format!(
                        "(concept :c/it :the xyz.c/it :as any)
                         (assert (c:1 :c/it* 1))
                         (concept :k/q :the app.k/q :as {any})
                         (concept :k/s :the app.k/s :as {any})
                         (concept :k/m :the app.k/m :as {any})
                         (rule (deduce (?x :k/q {value})) (?x :k/p {value}))
                         (rule (deduce (?x :k/s ?r)) (?x :k/p ?r))
                         (rule (deduce (?x :k/m* {value})) (?x :k/p {value}))
                         (concept :k/up :the xyz.k/up :as entity)
                         (concept :k/r :the xyz.k/r :as any)
                         (assert (c:1 :k/up c:1))
                         (rule (deduce (?x :k/r ?r)) (?x :k/p ?r))
                         (rule (deduce (?x :k/r ?r)) (?x :k/up ?y) (?y :k/r ?r))"
                    ))
                    .await?;
                let mut said_of = Vec::new();
                for relation in [":k/p", ":k/q", ":k/s", ":k/m*", ":k/r"] {
                    for (at, read) in READS.iter().enumerate() {
                        let (open, close) = if member { ("{:m ", "}") } else { ("", "") };
                        let read = read
                            .replace('R', relation)
                            .replace('<', open)
                            .replace(">)", &format!("{close})"));
                        let select = said(&mut notebook, &format!("(select {read})")).await;
                        said_of.push((
                            format!("{read} select"),
                            select.replace("{:m ", "").replace('}', ""),
                        ));
                        // A rule does not take a pattern under `unless`.
                        if read.contains("unless") {
                            continue;
                        }
                        let out = format!(":o/{}{at}*", &relation[3..4]);
                        let head = if read.contains("?v") { "?v" } else { "1" };
                        notebook
                            .submit(&format!(
                                "(concept {} :the xyz.o/{}{at} :as any)
                                 (rule (deduce (?x {out} {head})) {read})",
                                out.trim_end_matches('*'),
                                &relation[3..4]
                            ))
                            .await?;
                        let rule = said(&mut notebook, &format!("(select (?x {out} ?v))")).await;
                        said_of.push((format!("{read} rule"), rule));
                    }
                }
                answers.push(said_of);
            }
            // A value written out, or tied to the variable, is compared with
            // the last value where it is the plain value, and elects among
            // the records whose member is of its type where it is a member.
            let written = |read: &str| {
                ["\"done\"", "\"other\"", ":done)", ":done}"]
                    .iter()
                    .any(|constant| read.contains(constant))
            };
            for ((_, plain), (read, member)) in answers[0].iter().zip(&answers[1]) {
                assert!(!plain.contains("refused"), "{read}: {plain}");
                if plain != member && !written(read) {
                    unlike.push(format!(
                        "derived {derived}, {won_both} wins, {read}: {member:?}, not {plain:?}"
                    ));
                }
            }
            if won.len() == 2 {
                break;
            }
        }
        assert_eq!(won.len(), 2, "each value won, derived {derived}");
    }
    assert!(unlike.is_empty(), "{}", unlike.join("\n"));
    Ok(())
}

/// What a type says of a member of a member, of an item, of a member that
/// is not there and of a number: each read of the older `loser` and the
/// newer `winner`, two facts derived of one entity, and the value it gets.
#[dialog_common::test]
async fn it_reads_every_kind_of_member_by_its_type() -> Result<()> {
    const CASES: [(&str, &str, &str, &str); 15] = [
        (
            "{:a {:m (text ?v)}}",
            "{:a {:m \"t\"}}",
            "{:a {:m :k}}",
            "\"t\"",
        ),
        (
            "{:a {:m (text ?v)}}",
            "{:a {:m \"t\"}}",
            "{:a \"k\"}",
            "\"t\"",
        ),
        ("[(text ?v) _]", "[\"t\" 1]", "[:k 1]", "\"t\""),
        ("{:m (text ?v)}", "{:m \"t\"}", "\"k\"", "\"t\""),
        // One without the member is no record of a text at it.
        ("{:m (text ?v)}", "{:m \"t\"}", "{:n 1}", "\"t\""),
        // Nor is it a record with a member there, of whatever type (#1753).
        ("{:m ?v}", "{:m \"t\"}", "{:n 1}", "\"t\""),
        // Every type has to fit one record.
        (
            "{:m (text ?v) :n (text _)}",
            "{:m \"a\" :n \"b\"}",
            "{:m \"c\" :n :k}",
            "\"a\"",
        ),
        (
            "{:m (text ?v) :n (text _)}",
            "{:m \"a\" :n :k}",
            "{:m \"c\" :n 1}",
            "",
        ),
        // A member is the number it is: a natural is not read from a 4.3.
        ("{:m (natural ?v)}", "{:m 4}", "{:m 4.3}", "4"),
        ("{:m (float ?v)}", "{:m 1.5}", "{:m \"k\"}", "1.5"),
        // A named value is compared once the value of its type is elected.
        ("{:m \"a\" :n ?v}", "{:m \"a\" :n 1}", "{:m \"b\" :n 2}", ""),
        ("{:m \"a\" :n ?v}", "{:m \"a\" :n 1}", "{:m :k :n 2}", "1"),
        ("{:m 4 :n ?v}", "{:m 4 :n 1}", "{:m 4.3 :n 2}", ""),
        // The type a pattern gives a variable read whole.
        ("?r) (?r = {:m (text ?v)}", "{:m \"t\"}", "{:m :k}", "\"t\""),
        (
            "?r) (?r = {:m (text ?v)}",
            "{:m \"t\"}",
            "{:m \"u\"}",
            "\"u\"",
        ),
    ];
    let mut unlike = Vec::new();
    for (at, (read, loser, winner, wanted)) in CASES.into_iter().enumerate() {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                "(concept :c/a :the xyz.c/a :as any) (concept :c/b :the xyz.c/b :as any)
                 (concept :o/v :the xyz.o/v :as any)
                 (concept :k/p :the app.k/p :as any)
                 (rule (deduce (?x :k/p ?v)) (?x :c/a ?v))
                 (rule (deduce (?x :k/p ?v)) (?x :c/b ?v))",
            )
            .await?;
        notebook
            .submit(&format!("(assert (c:1 :c/a {loser}))"))
            .await?;
        notebook
            .submit(&format!("(assert (c:1 :c/b {winner}))"))
            .await?;
        let whole = said(&mut notebook, "(select (?x :k/p ?r))").await;
        assert_eq!(whole, format!("(c:1 :k/p {winner})"), "case {at}");
        let rule = format!("(rule (deduce (?x :o/v* ?v)) (?x :k/p {read}))");
        let refused = said(&mut notebook, &rule).await;
        let answered = refused + &said(&mut notebook, "(select (?x :o/v* ?v))").await;
        let expected = match wanted {
            "" => String::new(),
            _ => format!("(c:1 :o/v* {wanted})"),
        };
        if answered != expected {
            unlike.push(format!(
                "{read} of {loser} and {winner}: {answered:?}, not {expected:?}"
            ));
        }
    }
    assert!(unlike.is_empty(), "{}", unlike.join("\n"));
    Ok(())
}

/// A standing query is polled after each commit, and holds the newest text
/// whatever else is written after it.
#[dialog_common::test]
async fn it_keeps_a_standing_read_of_a_member_by_its_type() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let definitions =
        "(concept :c/k :the xyz.c/k :as keyword) (concept :c/any :the xyz.c/any :as any)
        (concept :k/p :the app.k/p :as {:m any})
        (rule (deduce (?x :k/p {:m ?v})) (?x :c/k ?v))
        (rule (deduce (?x :k/p {:m ?v})) (?x :c/any ?v))";
    notebook.submit(definitions).await?;
    let mut analyzer = Analyzer::new()?;
    let checked = check(&analyzer, definitions);
    analyzer.applied(&checked);
    let query = check(&analyzer, "(select (?x :k/p {:m (text ?v)}))")
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .context("a query")?;
    let mut kept = Live::new(notebook.branch.clone()).standing(query)?;
    let mut held = Vec::new();
    for (write, wanted) in [
        ("(assert (c:1 :c/any \"one\"))", vec!["\"one\""]),
        ("(assert (c:1 :c/k :k))", vec!["\"one\""]),
        ("(assert (c:1 :c/any \"two\"))", vec!["\"two\""]),
        ("(assert (c:1 :c/k :l))", vec!["\"two\""]),
        ("(assert (c:1 :c/any 7))", vec![]),
        ("(retract (c:1 :c/k :l))", vec![]),
        ("(assert (c:1 :c/any \"three\"))", vec!["\"three\""]),
    ] {
        notebook.submit(write).await?;
        if let Some(rows) = kept.poll(&notebook.operator).await? {
            held = rows.iter().map(ToString::to_string).collect();
        }
        let wanted: Vec<_> = wanted
            .into_iter()
            .map(|value| format!("(c:1 :k/p {{:m {value}}})"))
            .collect();
        assert_eq!(held, wanted, "after {write}");
    }
    Ok(())
}

/// The definitions and the rule that reads them in every order, written
/// here one by one or arriving by a pull.
#[dialog_common::test]
async fn it_elects_alike_whatever_order_the_definitions_come_in() -> Result<()> {
    const FORMS: [&str; 3] = [
        "(rule (deduce (?x :k/p {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :k/p {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :o/v* ?v)) (?x :k/p {:m (text ?v)}))",
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        for pulled in [false, true] {
            let (mut here, mut there) = Notebook::open_two().await?;
            let claims = format!(
                "{CLAIMS} (concept :o/v :the xyz.o/v :as any) (concept :k/p :the app.k/p :as {{:m any}})"
            );
            here.submit(&claims).await?;
            there.submit(&claims).await?;
            here.submit("(assert (c:1 :c/any \"done\"))").await?;
            here.submit("(assert (c:1 :c/k :done))").await?;
            for at in order {
                let to = if pulled { &mut there } else { &mut here };
                to.submit(FORMS[at]).await?;
            }
            if pulled {
                pull!(here, there);
            }
            let case = format!("{order:?}, pulled {pulled}");
            assert_eq!(winner(&mut here).await, ":done", "{case}");
            assert_eq!(
                said(&mut here, "(select (?x :o/v* ?v))").await,
                "(c:1 :o/v* \"done\")",
                "{case}"
            );
            assert_eq!(
                said(&mut here, "(select (?x :k/p {:m (text ?v)}))").await,
                "(c:1 :k/p {:m \"done\"})",
                "{case}"
            );
        }
    }
    Ok(())
}

/// A member read under `option` may be left out: the record without it is
/// one, and the record with another type there is none. A select and a rule
/// agree, over what two definitions conclude and over what two branches wrote.
#[dialog_common::test]
async fn it_elects_a_record_without_a_member_that_may_be_absent() -> Result<()> {
    const READ: &str = "{:n ?v :m (option (text ?w))}";
    const CLAIMS: &str = "(concept :c/a :the xyz.c/a :as any) (concept :c/b :the xyz.c/b :as any)
        (concept :k/p :the app.k/p :as any) (concept :o/v :the xyz.o/v :as any)";
    let mut wrong = Vec::new();
    for derived in [true, false] {
        for (loser, winner, wanted, number) in [
            ("{:m \"t\" :n 1}", "{:n 2}", "{:n 2}", 2),
            ("{:n 1}", "{:m :k :n 2}", "{:n 1}", 1),
            ("{:m \"t\" :n 1}", "{:m :k :n 2}", "{:m \"t\" :n 1}", 1),
        ] {
            let (mut here, mut there) = Notebook::open_two().await?;
            here.submit(CLAIMS).await?;
            if derived {
                here.submit("(rule (deduce (?x :k/p ?v)) (?x :c/a ?v))")
                    .await?;
                here.submit("(rule (deduce (?x :k/p ?v)) (?x :c/b ?v))")
                    .await?;
                here.submit(&format!("(assert (c:1 :c/a {loser}))")).await?;
                here.submit(&format!("(assert (c:1 :c/b {winner}))"))
                    .await?;
            } else {
                here.submit(&format!("(assert (c:1 :k/p {loser}))")).await?;
                // One commit more, so this one is the newer.
                there.submit(CLAIMS).await?;
                there.submit("(assert (c:2 :c/a 1))").await?;
                there
                    .submit(&format!("(assert (c:1 :k/p {winner}))"))
                    .await?;
                pull!(here, there);
            }
            here.submit(&format!("(rule (deduce (?x :o/v* ?v)) (?x :k/p {READ}))"))
                .await?;
            let whole = said(&mut here, "(select (?x :k/p ?r))").await;
            assert_eq!(whole, format!("(c:1 :k/p {winner})"), "derived {derived}");
            for (read, expected) in [
                (
                    format!("(select (?x :k/p {READ}))"),
                    format!("(c:1 :k/p {wanted})"),
                ),
                (
                    "(select (?x :o/v* ?v))".to_string(),
                    format!("(c:1 :o/v* {number})"),
                ),
            ] {
                let answered = said(&mut here, &read).await;
                if answered != expected {
                    wrong.push(format!(
                        "{loser} then {winner}, derived {derived}: {read} answers {answered}, not {expected}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
