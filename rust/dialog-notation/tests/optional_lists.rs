//! What only `(option ?x)` reads may be missing, and what a rule makes of it says
//! so too. A list takes the mark on its last part, and ends before it. A rule
//! that concludes, writes or retracts one such value alone does nothing where
//! there is none, and a record inside a record leaves the member out.

use anyhow::{Context as _, Result, bail};
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, CollectedError, Error, Step, check};
use dialog_repository::helpers::arrive;

#[path = "support/optional.rs"]
mod support;
use support::{
    ANY, CONCEPTS, Case, FACTS, ITEM, LIST, Program, ROWS, answers, compiled, filled, refusals,
    unrefused,
};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A rule that concludes one value alone, at `%`, and one whose record holds a
/// record.
const ALONE: &[Case] = &[
    Case {
        rule: "(rule (deduce (?i :item/copy %note)) ITEM)",
        select: "(select (?i :item/copy (option ?x)) (?i :item/name _))",
        answers: [
            &[r#"(i:1 :item/copy "oat")"#, "(i:2)"],
            &[
                r#"(i:1 :item/copy "oat")"#,
                r#"(i:2 :item/copy "free range")"#,
            ],
            &["(i:1)", "(i:2)"],
        ],
    },
    Case {
        rule: "(rule (deduce (?i :item/tag* %note)) ITEM)",
        select: "(select (?i :item/tag* ?x))",
        answers: [
            &[r#"(i:1 :item/tag* "oat")"#],
            &[
                r#"(i:1 :item/tag* "oat")"#,
                r#"(i:2 :item/tag* "free range")"#,
            ],
            &[],
        ],
    },
];

/// A record inside a record stays without the member that is missing, however
/// its own member is typed.
const INNER: &[Case] = &[
    Case {
        rule: "(rule (deduce (?i :item/any {:name ?name :in {:note %note}})) ITEM)",
        select: ANY,
        answers: [
            &[
                r#"(i:1 :item/any {:in {:note "oat"} :name "Milk"})"#,
                r#"(i:2 :item/any {:in {} :name "Eggs"})"#,
            ],
            &[
                r#"(i:1 :item/any {:in {:note "oat"} :name "Milk"})"#,
                r#"(i:2 :item/any {:in {:note "free range"} :name "Eggs"})"#,
            ],
            &[
                r#"(i:1 :item/any {:in {} :name "Milk"})"#,
                r#"(i:2 :item/any {:in {} :name "Eggs"})"#,
            ],
        ],
    },
    Case {
        rule: "(rule (deduce (?i :item/deep {:name ?name :in {:note %note}})) ITEM)",
        select: "(select (?i :item/deep ?x))",
        answers: [
            &[
                r#"(i:1 :item/deep {:in {:note "oat"} :name "Milk"})"#,
                r#"(i:2 :item/deep {:in {} :name "Eggs"})"#,
            ],
            &[
                r#"(i:1 :item/deep {:in {:note "oat"} :name "Milk"})"#,
                r#"(i:2 :item/deep {:in {:note "free range"} :name "Eggs"})"#,
            ],
            &[
                r#"(i:1 :item/deep {:in {} :name "Milk"})"#,
                r#"(i:2 :item/deep {:in {} :name "Eggs"})"#,
            ],
        ],
    },
];

/// Each place a list takes one that may be missing, as its last part.
const LISTS: &[Case] = &[
    // The value itself, with the name of the item before the note.
    Case {
        rule: "(rule (deduce (?i :item/any [?name %note])) ITEM)",
        select: ANY,
        answers: [
            &[
                r#"(i:1 :item/any ["Milk" "oat"])"#,
                r#"(i:2 :item/any ["Eggs"])"#,
            ],
            &[
                r#"(i:1 :item/any ["Milk" "oat"])"#,
                r#"(i:2 :item/any ["Eggs" "free range"])"#,
            ],
            &[r#"(i:1 :item/any ["Milk"])"#, r#"(i:2 :item/any ["Eggs"])"#],
        ],
    },
    // A list that starts with a keyword is no element of a page.
    Case {
        rule: "(rule (deduce (?i :item/any [:pair %note])) ITEM)",
        select: ANY,
        answers: [
            &[
                r#"(i:1 :item/any [:pair "oat"])"#,
                r#"(i:2 :item/any [:pair])"#,
            ],
            &[
                r#"(i:1 :item/any [:pair "oat"])"#,
                r#"(i:2 :item/any [:pair "free range"])"#,
            ],
            &[r#"(i:1 :item/any [:pair])"#, r#"(i:2 :item/any [:pair])"#],
        ],
    },
    // One an equality builds.
    Case {
        rule: "(rule (deduce (?i :item/any ?pair)) ITEM (?pair = [?name %note]))",
        select: ANY,
        answers: [
            &[
                r#"(i:1 :item/any ["Milk" "oat"])"#,
                r#"(i:2 :item/any ["Eggs"])"#,
            ],
            &[
                r#"(i:1 :item/any ["Milk" "oat"])"#,
                r#"(i:2 :item/any ["Eggs" "free range"])"#,
            ],
            &[r#"(i:1 :item/any ["Milk"])"#, r#"(i:2 :item/any ["Eggs"])"#],
        ],
    },
    // Read back with the mark, the shorter list is found too.
    Case {
        rule: "(rule (deduce (?i :item/any [?name %note])) ITEM)",
        select: "(select (?i :item/any [?n (option ?x)]))",
        answers: [
            &[
                r#"(i:1 :item/any ["Milk" "oat"])"#,
                r#"(i:2 :item/any ["Eggs"])"#,
            ],
            &[
                r#"(i:1 :item/any ["Milk" "oat"])"#,
                r#"(i:2 :item/any ["Eggs" "free range"])"#,
            ],
            &[r#"(i:1 :item/any ["Milk"])"#, r#"(i:2 :item/any ["Eggs"])"#],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all (distinct [?name %note]))) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all #{["Eggs"] ["Milk" "oat"]})"#],
            &[r#"(l:1 :list/all #{["Milk" "oat"] ["Eggs" "free range"]})"#],
            &[r#"(l:1 :list/all #{["Eggs"] ["Milk"]})"#],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all [... (distinct [?name %note])])) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all [["Eggs"] ["Milk" "oat"]])"#],
            &[r#"(l:1 :list/all [["Eggs" "free range"] ["Milk" "oat"]])"#],
            &[r#"(l:1 :list/all [["Eggs"] ["Milk"]])"#],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all [... {?name [?name %note]}])) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all [["Eggs"] ["Milk" "oat"]])"#],
            &[r#"(l:1 :list/all [["Eggs" "free range"] ["Milk" "oat"]])"#],
            &[r#"(l:1 :list/all [["Eggs"] ["Milk"]])"#],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all {:all [... (distinct [?name %note])] :name ?t})) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all {:all [["Eggs"] ["Milk" "oat"]] :name "Groceries"})"#],
            &[r#"(l:1 :list/all {:all [["Eggs" "free range"] ["Milk" "oat"]] :name "Groceries"})"#],
            &[r#"(l:1 :list/all {:all [["Eggs"] ["Milk"]] :name "Groceries"})"#],
        ],
    },
    // What holds the list that ends stands.
    Case {
        rule: "(rule (deduce (?l :list/all [... (distinct [?name [%note]])])) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all [["Eggs" []] ["Milk" ["oat"]]])"#],
            &[r#"(l:1 :list/all [["Eggs" ["free range"]] ["Milk" ["oat"]]])"#],
            &[r#"(l:1 :list/all [["Eggs" []] ["Milk" []]])"#],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all [... (distinct [?name {:note %note}])])) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all [["Eggs" {}] ["Milk" {:note "oat"}]])"#],
            &[r#"(l:1 :list/all [["Eggs" {:note "free range"}] ["Milk" {:note "oat"}]])"#],
            &[r#"(l:1 :list/all [["Eggs" {}] ["Milk" {}]])"#],
        ],
    },
    // A list of rows inside a list is one part of it.
    Case {
        rule: "(rule (deduce (?i :item/any [?name [... (distinct ?t)] %note])) ITEM \
               (?l :list/item* ?i) (?l :list/name ?t))",
        select: ANY,
        answers: [
            &[
                r#"(i:1 :item/any ["Milk" ["Groceries"] "oat"])"#,
                r#"(i:2 :item/any ["Eggs" ["Groceries"]])"#,
            ],
            &[
                r#"(i:1 :item/any ["Milk" ["Groceries"] "oat"])"#,
                r#"(i:2 :item/any ["Eggs" ["Groceries"] "free range"])"#,
            ],
            &[
                r#"(i:1 :item/any ["Milk" ["Groceries"]])"#,
                r#"(i:2 :item/any ["Eggs" ["Groceries"]])"#,
            ],
        ],
    },
];

/// Each rule, with a variable that may be missing at `%`.
fn cases() -> impl Iterator<Item = &'static Case> {
    ALONE.iter().chain(INNER).chain(LISTS)
}

/// A plain variable that may be missing is refused, and says to write what is
/// taken; so is one a premise of its type says is there.
#[dialog_common::test]
fn it_refuses_a_plain_variable_that_may_be_missing() -> Result<()> {
    let mut wrong = Vec::new();
    for case in cases() {
        let text = filled(case.rule, None);
        let found = refusals(&text)?;
        let [error @ Error::WritesUnmarked(_)] = &found[..] else {
            wrong.push(format!("{text}: {found:?}"));
            continue;
        };
        let error = error.to_string();
        if !error.contains("(option ?note)")
            || !(error.contains("(some ?note)") || error.contains("by which it is not"))
        {
            wrong.push(format!("{text}: {error}"));
        }
        let end = text.len() - 1;
        let kept = format!("{} (text ?note))", &text[..end]);
        for text in [filled(case.rule, Some("option")), kept] {
            let found = refusals(&text)?;
            if !found.is_empty() {
                wrong.push(format!("{text}: {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What a refusal says to write is the form as the author wrote it.
#[dialog_common::test]
fn it_says_what_to_write() -> Result<()> {
    for (rule, says) in [
        (
            ALONE[0].rule,
            "(?i :item/copy ?note) is concluded as if|`(option ?note)`",
        ),
        (LISTS[0].rule, "`[?name ?note]`|`[?name (option ?note)]`"),
        (LISTS[8].rule, "`[?note]`|`[(option ?note)]`"),
    ] {
        let text = filled(rule, None);
        let found = refusals(&text)?;
        let [error] = &found[..] else {
            bail!("{text}: {found:?}");
        };
        let error = error.to_string();
        assert!(
            says.split('|').all(|said| error.contains(said)),
            "{text}: {error}"
        );
    }
    // A concept that always has a value takes none that may be missing.
    let found = refusals(&format!("(rule (deduce (?i :item/told ?note)) {ITEM})"))?;
    let [error @ Error::WritesUnmarked(_)] = &found[..] else {
        bail!("{found:?}");
    };
    let error = error.to_string();
    assert!(
        error.contains("write `(some ?note)`") && !error.contains("write `(option"),
        "{error}"
    );
    let marked = format!("(rule (deduce (?i :item/told (option ?note))) {ITEM})");
    let found = refusals(&marked)?;
    assert!(
        matches!(&found[..], [Error::WritesOptional(..)]),
        "{found:?}"
    );
    Ok(())
}

/// A marked value is left out where it is missing, and what holds it stands.
#[dialog_common::test]
async fn it_leaves_out_what_is_missing() -> Result<()> {
    for case in cases() {
        let notebook = Notebook::open().await?;
        answers(&notebook.branch, &notebook.operator, case, "option").await?;
    }
    Ok(())
}

/// The same on the filesystem. A web page has none of its own; there the
/// provider is the one `it_leaves_out_what_is_missing` runs on.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn it_leaves_out_what_is_missing_on_the_filesystem() -> Result<()> {
    for case in [&ALONE[0], &INNER[1], &LISTS[0], &LISTS[5]] {
        let root = tempfile::tempdir()?;
        let (session, branch) = filesystem::branch(root.path()).await?;
        answers(&branch, &session, case, "option").await?;
    }
    Ok(())
}

/// A rule that writes or retracts one value alone, or several facts of the one
/// value, does it for the items that have one. A plain variable is refused,
/// and so are facts of several values, any of which may be the only one.
#[dialog_common::test]
async fn it_writes_nothing_where_the_one_value_is_missing() -> Result<()> {
    const GO: &str = "(rule (_ :item/go! {:item ?i}) (?i :item/name ?name) \
                      (?i :item/note (option ?note)) (?i :item/size (option ?size))";
    let asked = "(select (?i :item/copy (option ?c) :item/note (option ?n)) (?i :item/name _))";
    for (writes, verb, milk) in [
        (
            "(assert (?i :item/copy %note))",
            "written",
            r#"(i:1 :item/copy "oat" :item/note "oat")"#,
        ),
        ("(retract (?i :item/note %note))", "retracted", "(i:1)"),
        (
            "(retract (?i :item/note %note)) (assert (?i :item/copy %note))",
            "written",
            r#"(i:1 :item/copy "oat")"#,
        ),
    ] {
        let plain = format!("{GO} {})", filled(writes, None));
        let found = refusals(&plain)?;
        assert!(
            found
                .iter()
                .all(|error| matches!(error, Error::WritesUnmarked(_))),
            "{plain}: {found:?}"
        );
        assert!(
            found.iter().any(|error| error
                .to_string()
                .contains(&format!("is {verb} as if ?note"))),
            "{plain}: {found:?}"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(CONCEPTS).await?;
        notebook.submit(FACTS).await?;
        notebook
            .submit(&format!("{GO} {})", filled(writes, Some("option"))))
            .await?;
        notebook.submit("(:item/go! {:item i:1})").await?;
        notebook.submit("(:item/go! {:item i:2})").await?;
        assert_eq!(notebook.submit(asked).await?.0, [milk, "(i:2)"], "{writes}");
    }
    let several = format!(
        "{GO} (retract (?i :item/size (option ?size))) (assert (?i :item/copy (option ?note))))"
    );
    let found = refusals(&several)?;
    assert!(
        matches!(&found[..], [Error::Refused(said)] if said.contains("nothing else is written")),
        "{found:?}"
    );
    Ok(())
}

/// A rule that asserts and retracts the one value was stored before as one that
/// marks it, and is stored now as one that reads it as there. The two stand
/// beside each other in a branch and do what one of them does.
#[dialog_common::test]
async fn it_runs_beside_the_rule_an_older_release_stored() -> Result<()> {
    let text = "(rule (_ :item/go! {:item ?i}) (?i :item/note (option ?note)) \
                (assert (?i :item/copy (option ?note))) (retract (?i :item/note (option ?note))))";
    let asked = "(select (?i :item/copy (option ?c) :item/note (option ?n)) (?i :item/name _))";
    let done = [r#"(i:1 :item/copy "oat")"#, "(i:2)"];
    let old = compiled(text)?.into_iter().find_map(|step| match step {
        Step::Induce(rule) => Some(rule),
        _ => None,
    });
    let old = old.context("an effect")?;
    for both in [false, true] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CONCEPTS).await?;
        notebook.submit(FACTS).await?;
        let mut changes = Changes::new();
        (*old).clone().assert(&mut changes);
        arrive(&notebook.branch, &notebook.operator, changes).await?;
        if both {
            let checked = check(
                &Analyzer::new()?,
                &notebook.branch,
                &format!("{CONCEPTS}{text}"),
                &notebook.operator,
            )
            .await?;
            let new = checked.steps().iter().find_map(|step| match step {
                Step::Induce(rule) => Some(rule.this()),
                _ => None,
            });
            assert!(new.is_some_and(|new| new != old.this()), "{text}");
            notebook.submit(text).await?;
        }
        notebook.submit("(:item/go! {:item i:1})").await?;
        notebook.submit("(:item/go! {:item i:2})").await?;
        assert_eq!(notebook.submit(asked).await?.0, done, "{both}");
    }
    Ok(())
}

/// Only the last part of a list may be missing: before the end, or beside the
/// rows of others, what stands behind it would stand in its place. Such a list
/// is refused, plain or marked, in what a rule makes and in what it or a select
/// reads, and nothing is written. An element of a page is no list.
#[dialog_common::test]
async fn it_refuses_a_list_with_another_part_that_may_be_missing() -> Result<()> {
    let notebook = Notebook::open().await?;
    let mut program = Program::open(&notebook.branch, &notebook.operator).await?;
    program.write(FACTS).await?;
    let head = notebook.branch.revision();
    let rule = |fact: &str, rest: &str| format!("(rule (deduce {fact}) {ITEM} {rest})");
    let first = "{:note (option ?note) :name ?name}";
    for (text, list, record) in [
        (
            rule("(?i :item/any [?note ?name])", ""),
            "[?note ?name]",
            first,
        ),
        (
            rule("(?i :item/any [(option ?note) ?name])", ""),
            "[(option ?note) ?name]",
            first,
        ),
        (
            rule("(?i :item/any {:in [[?note ?name]]})", ""),
            "[?note ?name]",
            first,
        ),
        (
            rule("(?i :item/any ?pair)", "(?pair = [?note ?name])"),
            "[?note ?name]",
            first,
        ),
        (
            format!("(rule (deduce (?l :list/all [?note ... (distinct ?i)])) {ROWS})"),
            "[?note ... (distinct ?i)]",
            "{:note (option ?note) :rest [... (distinct ?i)]}",
        ),
        (
            format!("(rule (deduce (?l :list/all (distinct [?name (option ?note) ?i]))) {ROWS})"),
            "[?name (option ?note) ?i]",
            "{:name ?name :note (option ?note) :i ?i}",
        ),
        (
            "(rule (deduce (?i :item/copy ?name)) (?i :item/any [(option ?note) ?name]))".into(),
            "[(option ?note) ?name]",
            first,
        ),
        (
            "(select (?i :item/any [(option ?note) ?name]))".into(),
            "[(option ?note) ?name]",
            first,
        ),
        (
            format!(
                "(rule (_ :item/go! {{:item ?i}}) {ITEM} (assert (?i :item/any [?note ?name])))"
            ),
            "[?note ?name]",
            first,
        ),
    ] {
        let checked = check(&program.analyzer, program.branch, &text, program.env).await?;
        let found: Vec<_> = checked
            .refusals()
            .filter_map(|said| said.refusal.clone())
            .collect();
        let [error @ Error::PartMissing(said, part, instead)] = &found[..] else {
            bail!("{text}: {found:?}");
        };
        assert_eq!(
            (&**said, &**part, instead.as_deref()),
            (list, "?note", Some(record)),
            "{text}"
        );
        assert!(error.to_string().contains(record), "{error}");
        assert_eq!(notebook.branch.revision(), head, "{text}");
    }
    // A constant has no name to stand under, so no record is written out.
    let found = refusals(&rule("(?i :item/any [\"a\" (option ?note) ?name])", ""))?;
    let [error @ Error::PartMissing(_, _, None)] = &found[..] else {
        bail!("{found:?}");
    };
    assert!(
        error.to_string().contains("Write a record, which"),
        "{error}"
    );
    assert_eq!(notebook.branch.revision(), head);
    program
        .write(&format!(
            "(view/html (?i :item/view [:p (option ?note) ?name]) {ITEM})"
        ))
        .await
}

/// Lists of rows inside a list stay lists of their own, wherever they stand.
/// `... ROW` in the list itself is more of its items. In a page a list of rows
/// is no element, and is refused.
#[dialog_common::test]
async fn it_keeps_a_list_of_rows_inside_a_list() -> Result<()> {
    for (value, expected) in [
        (
            "[?t [... (distinct ?name)]]",
            r#"["Groceries" ["Eggs" "Milk"]]"#,
        ),
        (
            "[?t ... (distinct ?name)]",
            r#"["Groceries" "Eggs" "Milk"]"#,
        ),
        (
            "[[... (distinct ?name)] ?t]",
            r#"[["Eggs" "Milk"] "Groceries"]"#,
        ),
        (
            "[?t [[... (distinct ?name)]]]",
            r#"["Groceries" [["Eggs" "Milk"]]]"#,
        ),
        (
            "[[... (distinct ?name)] [... (distinct {:n ?name})] ?t]",
            r#"[["Eggs" "Milk"] [{:n "Eggs"} {:n "Milk"}] "Groceries"]"#,
        ),
        (
            "{:in [?t [... (distinct ?name)]]}",
            r#"{:in ["Groceries" ["Eggs" "Milk"]]}"#,
        ),
        (
            "{:html [:ul [:p ?t] ... (distinct [:li ?name])]}",
            r#"{:html [:ul [:p "Groceries"] [:li "Eggs"] [:li "Milk"]]}"#,
        ),
        (
            "{:as [:ul [... (distinct [:li ?name])]]}",
            r#"{:as [:ul [[:li "Eggs"] [:li "Milk"]]]}"#,
        ),
    ] {
        let notebook = Notebook::open().await?;
        let (branch, env) = (&notebook.branch, &notebook.operator);
        let mut author = Program::open(branch, env).await?;
        author.write(FACTS).await?;
        author
            .write(&format!(
                "(rule (deduce (?l :list/all {value})) (?l :list/name ?t) (?l :list/item* ?i) \
                 (?i :item/name ?name))"
            ))
            .await?;
        let second = Program::open(branch, env).await?;
        for program in [&author, &second] {
            assert_eq!(
                program.rows(LIST).await?,
                [format!("(l:1 :list/all {expected})")],
                "{value}"
            );
        }
    }
    let page = refusals(&format!(
        "(rule (deduce (?l :list/all {{:html [:ul [... (distinct [:li ?name])]]}})) {ROWS})"
    ))?;
    assert!(
        matches!(&page[..], [Error::Shape(ShapeError::Unplaced { .. })]),
        "{page:?}"
    );
    Ok(())
}

/// `... PATTERN` takes a part of every item side by side, so none of them may be
/// missing: a select and a rule that mark one are refused, in a list and in a
/// set, and nothing is written. The error says how to read the items one at a
/// time, which finds the shorter list too.
#[dialog_common::test]
async fn it_refuses_a_part_of_every_item_that_may_be_missing() -> Result<()> {
    let notebook = Notebook::open().await?;
    let mut program = Program::open(&notebook.branch, &notebook.operator).await?;
    program
        .write(
            r#"(assert (l:1 :list/all [["Milk" "oat"]]))
               (assert (l:2 :list/all [["Eggs"]]))
               (assert (l:3 :list/all [{:n "Eggs"} {:n "Milk" :o "oat"}]))"#,
        )
        .await?;
    let head = notebook.branch.revision();
    for (each, name) in [
        ("[?item (option ?note)]", "note"),
        ("{:n ?item :o (option ?note)}", "note"),
        ("[?item [(option ?note)]]", "note"),
    ] {
        for (open, close) in [("[", "]"), ("[?first ", "]"), ("#{", "}")] {
            let text = format!("(select (?l :list/all {open}... {each}{close}))");
            let checked = check(&program.analyzer, program.branch, &text, program.env).await?;
            let found: Vec<_> = checked
                .refusals()
                .filter_map(|said| said.refusal.clone())
                .collect();
            let [
                error @ Error::Collected(CollectedError::MemberMissing {
                    name: said,
                    each: whole,
                    ..
                }),
            ] = &found[..]
            else {
                bail!("{text}: {found:?}");
            };
            assert_eq!((&**said, &**whole), (name, each), "{text}");
            let way = format!("(?all collection-member {each})");
            assert!(error.to_string().contains(&way), "{error}");
            assert_eq!(notebook.branch.revision(), head, "{text}");
        }
    }
    let rule = "(rule (deduce (?l :list/view {:html [... ?item]})) \
                (?l :list/all [... [?item (option ?note)]]))";
    let found = refusals(rule)?;
    assert!(
        matches!(
            &found[..],
            [Error::Collected(CollectedError::MemberMissing { .. })]
        ),
        "{found:?}"
    );
    // What the error says to write.
    let read = |each: &str| format!("(select (?l :list/all ?all) (?all collection-member {each}))");
    assert_eq!(
        program.rows(&read("[?item (option ?note)]")).await?,
        [
            r#"(l:1 :list/all [["Milk" "oat"]])"#,
            r#"(l:2 :list/all [["Eggs"]])"#
        ]
    );
    assert_eq!(
        program.rows(&read("{:n ?item :o (option ?note)}")).await?,
        [r#"(l:3 :list/all [{:n "Eggs"} {:n "Milk" :o "oat"}])"#]
    );
    // An item is always there, so the mark on it changes nothing.
    // `(some ?x)` skips a list with an item that has no such part, as `?x` does.
    for (marked, plain, found) in [
        ("[... (option ?x)]", "[... ?x]", 3),
        ("[?first ... (option ?x)]", "[?first ... ?x]", 3),
        ("[... (some ?x)]", "[... ?x]", 3),
        ("[... [?item (some ?note)]]", "[... [?item ?note]]", 1),
    ] {
        let read = |list: &str| format!("(select (?l :list/all {list}))");
        let rows = program.rows(&read(marked)).await?;
        assert_eq!(rows.len(), found, "{marked}: {rows:?}");
        assert_eq!(rows, program.rows(&read(plain)).await?, "{marked}");
    }
    Ok(())
}

/// A rule that writes a list writes one that ends before what is missing.
#[dialog_common::test]
async fn it_writes_a_list_that_ends_before_what_is_missing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    notebook.submit(FACTS).await?;
    notebook
        .submit(&format!(
            "(rule (_ :item/go! {{:item ?i}}) {ITEM} (assert (?i :item/any [?name (option ?note)])))"
        ))
        .await?;
    notebook.submit("(:item/go! {:item i:1})").await?;
    notebook.submit("(:item/go! {:item i:2})").await?;
    assert_eq!(
        notebook.submit(ANY).await?.0,
        [
            r#"(i:1 :item/any ["Milk" "oat"])"#,
            r#"(i:2 :item/any ["Eggs"])"#
        ]
    );
    // Without the mark only a list with both parts is found.
    assert_eq!(
        notebook
            .submit("(select (?i :item/any [?name ?note]))")
            .await?
            .0,
        [r#"(i:1 :item/any ["Milk" "oat"])"#]
    );
    Ok(())
}

/// A rule a peer stored with a list this release refuses is refused nowhere: the
/// list is there where its parts are, and what else the branch holds answers as
/// before.
#[dialog_common::test]
async fn it_answers_a_peers_list_with_a_part_that_may_be_missing() -> Result<()> {
    for (rule, select, expected) in [
        (
            format!("(rule (deduce (?i :item/any [?name ?note])) {ITEM})"),
            ANY,
            r#"(i:1 :item/any ["Milk" "oat"])"#,
        ),
        (
            format!("(rule (deduce (?i :item/any [(option ?note) ?name])) {ITEM})"),
            ANY,
            r#"(i:1 :item/any ["oat" "Milk"])"#,
        ),
        (
            format!("(rule (deduce (?l :list/all [... (distinct [?note ?name])])) {ROWS})"),
            LIST,
            r#"(l:1 :list/all [["oat" "Milk"]])"#,
        ),
    ] {
        let notebook = Notebook::open().await?;
        let (branch, env) = (&notebook.branch, &notebook.operator);
        let mut reader = Program::open(branch, env).await?;
        reader.write(FACTS).await?;
        let names = "(select (?i :item/name ?name))";
        let before = reader.rows(names).await?;
        let stored = unrefused(&rule)?;
        assert!(!stored.is_empty(), "{rule}");
        let mut changes = Changes::new();
        for rule in stored {
            rule.assert(&mut changes);
        }
        arrive(branch, env, changes).await?;
        for _ in 0..2 {
            assert_eq!(reader.rows(select).await?, [expected], "{rule}");
            assert_eq!(reader.rows(names).await?, before, "{rule}");
            // And in a program started after it arrived.
            reader = Program::open(branch, env).await?;
        }
    }
    Ok(())
}
