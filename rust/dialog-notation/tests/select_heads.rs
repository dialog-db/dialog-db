//! `(select HEAD premise…)`: a select that says what an answer is, a record
//! or a list, filled in for each answer. A fact stands alone, and one with
//! premises after it is refused, showing the record to write.

use anyhow::{Context as _, Result, anyhow};
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::live::Live;
use dialog_notation::syntax_rules::stored;
use dialog_notation::{Error, Syntax, read};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Four items: two of one name and place, one with no tag, one with two.
const HELD: &str = r#"
    (concept :g/name :the app.g/name :as text)
    (concept :g/tag :the app.g/tag :as text)
    (concept :g/pos :the app.g/pos :as integer)
    (concept :out/most :the app.out/most :as text)
    (assert (item:1 :g/name "Oat")) (assert (item:1 :g/pos 2))
    (assert (item:2 :g/name "Rye")) (assert (item:2 :g/pos 1))
    (assert (item:3 :g/name "Oat")) (assert (item:3 :g/pos 3))
    (assert (item:4 :g/name "Oat")) (assert (item:4 :g/pos 3))
    (assert (item:1 :g/tag* "a"))
    (assert (item:2 :g/tag* "a")) (assert (item:2 :g/tag* "b"))"#;

async fn held() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(HELD).await?;
    Ok(notebook)
}

/// Each select answers what stands beside it.
async fn answer(cases: &[(&str, &[&str])]) -> Result<()> {
    let mut notebook = held().await?;
    for (select, expected) in cases {
        let (rows, _) = notebook.submit(select).await.context(select.to_string())?;
        assert_eq!(&rows, expected, "{select}");
    }
    Ok(())
}

/// Why `text` is refused.
async fn refused(notebook: &mut Notebook, text: &str) -> Result<Error> {
    match notebook.submitted(text).await {
        Ok((rows, _)) => Err(anyhow!("{text} is accepted: {rows:?}")),
        Err(error) => error.downcast::<Error>().context(text.to_string()),
    }
}

/// A head holds variables and constants in any shape, and equal answers come
/// once.
#[dialog_common::test]
async fn it_fills_a_record_or_a_list_for_each_answer() -> Result<()> {
    answer(&[
        (
            "(select {:query :items :item ?i :name ?n} (?i :g/name ?n) (?i :g/pos 3))",
            &[
                r#"{:query :items :item item:3 :name "Oat"}"#,
                r#"{:query :items :item item:4 :name "Oat"}"#,
            ],
        ),
        (
            "(select [?i ?n] (?i :g/name ?n) (?i :g/pos 1))",
            &[r#"[item:2 "Rye"]"#],
        ),
        (
            "(select [?n] (?i :g/name ?n))",
            &[r#"["Oat"]"#, r#"["Rye"]"#],
        ),
        (
            "(select {:query :items} (_ :g/name _))",
            &["{:query :items}"],
        ),
        (
            r#"(select {:a [1 ?n {:b ?i}] :s #{?n} "k" true} (?i :g/name ?n) (?i :g/pos 1))"#,
            &[r#"{:a [1 "Rye" {:b item:2}] :s #{"Rye"} "k" true}"#],
        ),
        (
            "(select {:x ?x} (item:1 :g/pos ?p) ({:of ?p :with 1} math-sum ?x))",
            &["{:x 3}"],
        ),
        (r#"(select {:i ?i} (?i :g/name "Zed"))"#, &[]),
    ])
    .await
}

/// A head gathers for each combination of the variables it holds outside a
/// gather. No match gives no answer.
#[dialog_common::test]
async fn it_gathers_for_each_of_the_other_variables() -> Result<()> {
    answer(&[
        (
            "(select {:item ?i :tags (count ?t)} (?i :g/name _) (?i :g/tag* ?t))",
            &["{:item item:1 :tags 1}", "{:item item:2 :tags 2}"],
        ),
        (
            "(select [?n (count ?i)] (?i :g/name ?n))",
            &[r#"["Oat" 3]"#, r#"["Rye" 1]"#],
        ),
        ("(select {:n (count ?i)} (?i :g/name _))", &["{:n 4}"]),
        (r#"(select {:n (count ?i)} (?i :g/name "Zed"))"#, &[]),
        (
            "(select {:most (max ?p) :least (min ?p) :names (distinct ?n)}
               (?i :g/pos ?p) (?i :g/name ?n))",
            &[r#"{:most 3 :least 1 :names #{"Oat" "Rye"}}"#],
        ),
    ])
    .await
}

/// A value that may be missing is marked, and its member or item is left out
/// where there is none. Gathered, none of them is `0` and `#{}`.
#[dialog_common::test]
async fn it_leaves_out_what_may_be_missing() -> Result<()> {
    answer(&[
        (
            "(select {:item ?i :tag (option ?t)} (?i :g/pos 3) (?i :g/tag* (option ?t)))",
            &["{:item item:3}", "{:item item:4}"],
        ),
        (
            "(select [?i (option ?t)] (?i :g/name _) (?i :g/tag* (option ?t)))",
            &[
                r#"[item:1 "a"]"#,
                r#"[item:2 "a"]"#,
                r#"[item:2 "b"]"#,
                "[item:3]",
                "[item:4]",
            ],
        ),
        (
            "(select {:item ?i :n (count ?t) :tags (distinct ?t)}
               (?i :g/name _) (?i :g/tag* (option ?t)))",
            &[
                r#"{:item item:1 :n 1 :tags #{"a"}}"#,
                r#"{:item item:2 :n 2 :tags #{"a" "b"}}"#,
                "{:item item:3 :n 0 :tags #{}}",
                "{:item item:4 :n 0 :tags #{}}",
            ],
        ),
        (
            "(select {:tag (option ?t) :n (count ?i)} (?i :g/name _) (?i :g/tag* (option ?t)))",
            &["{:n 2}", r#"{:tag "a" :n 2}"#, r#"{:tag "b" :n 1}"#],
        ),
    ])
    .await?;
    let mut notebook = held().await?;
    let unmarked = "(select {:tag ?t} (?i :g/name _) (?i :g/tag (option ?t)))";
    let why = refused(&mut notebook, unmarked).await?;
    assert!(why.to_string().contains(":tag (option ?t)"), "{why}");
    Ok(())
}

/// A spread in a head lists the rows by their key, for each combination of
/// the other variables, and rows that show the same are each listed.
#[dialog_common::test]
async fn it_spreads_rows_by_their_key() -> Result<()> {
    answer(&[
        (
            "(select [:ul ?n ... {?p [:li ?i]} :end] (?i :g/name ?n) (?i :g/pos ?p))",
            &[
                r#"[:ul "Oat" [:li item:1] [:li item:3] [:li item:4] :end]"#,
                r#"[:ul "Rye" [:li item:2] :end]"#,
            ],
        ),
        (
            "(select {:n ?n :all [... {?p ?n}] :of (count ?i)} (?i :g/name ?n) (?i :g/pos ?p))",
            &[
                r#"{:n "Oat" :all ["Oat" "Oat" "Oat"] :of 3}"#,
                r#"{:n "Rye" :all ["Rye"] :of 1}"#,
            ],
        ),
    ])
    .await
}

/// A fact with premises after it is refused, and the select its refusal shows
/// runs.
#[dialog_common::test]
async fn it_refuses_a_fact_with_premises_showing_what_to_write() -> Result<()> {
    let mut notebook = held().await?;
    for (select, written, rows) in [
        (
            "(select (?i :g/name ?n) (?i :g/tag* ?t))",
            "(select {:i ?i :n ?n} (?i :g/name ?n) (?i :g/tag* ?t))",
            2,
        ),
        (
            "(select (?i :out/most (max ?t)) (?i :g/tag* ?t))",
            "(select {:i ?i :most (max ?t)} (?i :g/tag* ?t))",
            2,
        ),
        (
            "(select (?i :g/name ?n :g/tag* (option ?t)) (?i :g/pos _))",
            "(select {:i ?i :n ?n :t (option ?t)} \
             (?i :g/name ?n :g/tag* (option ?t)) (?i :g/pos _))",
            5,
        ),
        (
            r#"(select (item:1 :g/name "Oat") (item:1 :g/tag* "a"))"#,
            r#"(select {:found true} (item:1 :g/name "Oat") (item:1 :g/tag* "a"))"#,
            1,
        ),
    ] {
        let why = refused(&mut notebook, select).await?;
        let Error::Conditioned(_, shown) = &why else {
            panic!("{select}: {why:?}");
        };
        assert_eq!(shown, written, "{select}");
        assert!(why.to_string().contains(written), "{why}");
        assert_eq!(notebook.submit(written).await?.0.len(), rows, "{written}");
    }
    Ok(())
}

/// A value that an equality or a comparison names first is answered as it is:
/// it is no entity a row could be of.
#[dialog_common::test]
async fn it_answers_a_value_that_an_equality_names_first() -> Result<()> {
    let mut notebook = held().await?;
    for tie in ["(?n = ?m)", "(?n = \"Oat\")", "(?n = ?m) (text ?m)"] {
        let select = format!("(select [?n] (item:1 :g/name ?n) {tie})");
        let (rows, _) = notebook.submit(&select).await?;
        assert_eq!(rows, [r#"["Oat"]"#], "{select}");
    }
    Ok(())
}

/// What a head may not be or hold is refused at the check, with the reason.
#[dialog_common::test]
async fn it_refuses_a_head_that_no_answer_fills() -> Result<()> {
    let mut notebook = held().await?;
    for (select, says) in [
        ("(select {:x ?x})", "no condition"),
        ("(select [?x])", "no condition"),
        ("(select #{?n} (?i :g/name ?n))", "is a set"),
        ("(select {:x _} (?i :g/name _))", "`_` is no value"),
        ("(select {:x ?z} (?i :g/name _))", "says ?z"),
        (
            "(select {:x ?t} (?i :g/name _) (unless (?i :g/tag* ?t)))",
            "says ?t",
        ),
        ("(select {:x (text ?n)} (?i :g/name ?n))", "holds (text ?n)"),
        (
            "(select {:x (max ?t)} (?i :g/name _) (?i :g/tag* (option ?t)))",
            "max of none",
        ),
    ] {
        let why = refused(&mut notebook, select).await?;
        let Error::Refused(said) = &why else {
            panic!("{select}: {why:?}");
        };
        assert!(said.contains(says), "{select}: {said}");
    }
    Ok(())
}

/// `_` as the entity of a lone fact is any: each answer shows the entity it
/// has. With `*` they are the facts the same retraction takes.
#[dialog_common::test]
async fn it_shows_what_a_retraction_of_any_entity_takes() -> Result<()> {
    for (fact, shown) in [
        (
            r#"(_ :g/tag* "a")"#,
            &[r#"(item:1 :g/tag* "a")"#, r#"(item:2 :g/tag* "a")"#][..],
        ),
        (
            "(_ :g/tag* _)",
            &[
                r#"(item:1 :g/tag* "a")"#,
                r#"(item:2 :g/tag* "a")"#,
                r#"(item:2 :g/tag* "b")"#,
            ],
        ),
    ] {
        let mut notebook = held().await?;
        let every = "(select (?i :g/tag* ?t))";
        let before = notebook.submit(every).await?.0;
        let selected = notebook.submit(&format!("(select {fact})")).await?.0;
        assert_eq!(selected, shown, "{fact}");
        notebook.submit(&format!("(retract {fact})")).await?;
        let after = notebook.submit(every).await?.0;
        let taken = before.into_iter().filter(|row| !after.contains(row));
        assert_eq!(taken.collect::<Vec<_>>(), selected, "{fact}");
    }
    Ok(())
}

/// The answers of a select kept standing follow what changes, its gathers
/// too.
#[dialog_common::test]
async fn it_follows_what_changes() -> Result<()> {
    for select in [
        "(select {:query :tags :item ?i :tag ?t} (?i :g/name _) (?i :g/tag* ?t))",
        "(select [?n (count ?i)] (?i :g/name ?n))",
        "(select {:item ?i :n (count ?t)} (?i :g/name _) (?i :g/tag* (option ?t)))",
        "(select {:most (max ?t)} (?i :g/name _) (?i :g/tag* ?t))",
        "(select [... {?p ?i}] (?i :g/name _) (?i :g/pos ?p))",
    ] {
        let mut notebook = held().await?;
        let live = Live::new(notebook.branch.clone());
        let mut standing = live.standing(notebook.select(select)?)?;
        let env = notebook.operator.clone();
        let mut held = Vec::new();
        for change in [
            "",
            r#"(assert (item:3 :g/tag* "c"))"#,
            r#"(retract (item:3 :g/tag* "c"))"#,
            r#"(assert (item:5 :g/name "Oat")) (assert (item:5 :g/pos 0))"#,
            "(retract (item:5 :g/name _))",
        ] {
            notebook.submit(change).await?;
            if let Some(answers) = standing.poll(&env).await? {
                held = answers.iter().map(ToString::to_string).collect();
                held.sort();
            }
            let asked = notebook.submit(select).await?.0;
            assert_eq!(held, asked, "{select} after {change}");
        }
    }
    Ok(())
}

/// A macro that writes a fact with conditions is refused where it is defined.
/// One stored before a select had a head still writes it: a use of it is
/// refused, saying that its rule is to be defined again and what it should
/// write, and nothing else stops.
#[dialog_common::test]
async fn it_refuses_a_select_a_macro_writes_without_a_head() -> Result<()> {
    let macros = |select: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `{select}))
               (?f :syntax-form `(app/tagged ?n ?tag)))"
        )
    };
    let old = macros("(select (?i :g/name ?n) (?i :g/tag* ?tag))");
    let mut notebook = held().await?;
    let why = refused(&mut notebook, &old).await?;
    assert!(matches!(why, Error::Conditioned(..)), "{why:?}");

    let claims: Vec<Syntax> = trees(HELD)?;
    let claims: Vec<Syntax> = (claims.into_iter())
        .filter(|tree| tree.applies() == Some("concept"))
        .collect();
    let rule = trees(&old)?.remove(0);
    let mut arrived = Changes::new();
    stored(&rule, &claims)?.assert(&mut arrived);
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, arrived).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let used = r#"(app/tagged ?n "b")"#;
    let why = refused(&mut notebook, used).await?;
    let Error::Refused(said) = &why else {
        panic!("{why:?}");
    };
    assert!(said.contains("Define that rule again"), "{said}");
    let shown = said.split('`').nth(1).context("a select")?;
    assert!(shown.starts_with("(select {:x"), "{said}");
    assert_eq!(notebook.submit(shown).await?.0.len(), 1, "{said}");
    let (rows, _) = notebook.submit("(select (?i :g/name _))").await?;
    assert_eq!(rows.len(), 4);

    let mut notebook = held().await?;
    let new = macros("(select {:item ?i :name ?n} (?i :g/name ?n) (?i :g/tag* ?tag))");
    notebook.submit(&new).await?;
    let (rows, _) = notebook.submit(used).await?;
    assert_eq!(rows, ["{:item item:2 :name \"Rye\"}"]);
    Ok(())
}

fn trees(text: &str) -> Result<Vec<Syntax>> {
    let forms = read(text)?;
    Ok(forms
        .iter()
        .map(Syntax::try_from)
        .collect::<Result<_, _>>()?)
}

/// A symbol in a head has a quote, as anywhere a value stands, and shows it. A
/// name without one is refused, wherever in the head it is written.
#[dialog_common::test]
async fn it_takes_a_symbol_with_its_quote_alone() -> Result<()> {
    let premise = "(?i :g/name \"Rye\") (?i :g/tag* ?t)";
    let mut notebook = held().await?;
    for head in [
        "{:kind NAME :item ?i}",
        "{:kind {:of NAME} :item ?i}",
        "[NAME ?i]",
        "[?i [NAME]]",
        "{:kind NAME :tags (count ?t)}",
        "[... {?t [?i NAME]}]",
    ] {
        for name in ["foo", "foo/bar"] {
            let bare = head.replace("NAME", name);
            let why = refused(&mut notebook, &format!("(select {bare} {premise})")).await?;
            assert!(
                matches!(&why, Error::Unquoted(said) if said == name),
                "{bare}: {why:?}"
            );
            let quoted = head.replace("NAME", &format!("'{name}"));
            let (rows, _) = notebook
                .submit(&format!("(select {quoted} {premise})"))
                .await?;
            assert!(!rows.is_empty(), "{quoted}");
            for row in &rows {
                assert!(row.contains(&format!("'{name}")), "{quoted}: {row}");
            }
        }
    }
    Ok(())
}
