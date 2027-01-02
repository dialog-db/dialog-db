//! `(query (deduce (my:row :my/row* HEAD)) premise…)`: a select that says what an answer is, a record
//! or a list, filled in for each answer. A fact stands alone, and one with
//! premises after it is refused, showing the record to write.

use anyhow::{Context as _, Result, anyhow};
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::live::Live;
use dialog_notation::syntax_rules::stored;
use dialog_notation::view::shape::ShapeError;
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
            "(query (deduce (my:row :my/row* {:query :items :item ?i :name ?n})) (?i :g/name ?n) (?i :g/pos 3))",
            &[
                r#"{:query :items :item item:3 :name "Oat"}"#,
                r#"{:query :items :item item:4 :name "Oat"}"#,
            ],
        ),
        (
            "(query (deduce (my:row :my/row* [?i ?n])) (?i :g/name ?n) (?i :g/pos 1))",
            &[r#"[item:2 "Rye"]"#],
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?i :g/name ?n))",
            &[r#"["Oat"]"#, r#"["Rye"]"#],
        ),
        (
            "(query (deduce (my:row :my/row* {:query :items})) (_ :g/name _))",
            &["{:query :items}"],
        ),
        (
            r#"(query (deduce (my:row :my/row* {:a [1 ?n {:b ?i}] :s #{?n} "k" true})) (?i :g/name ?n) (?i :g/pos 1))"#,
            &[r#"{:a [1 "Rye" {:b item:2}] :s #{"Rye"} :k true}"#],
        ),
        (
            "(query (deduce (my:row :my/row* {:x ?x})) (item:1 :g/pos ?p) ({:of ?p :with 1} math-sum ?x))",
            &["{:x 3}"],
        ),
        (r#"(query (deduce (my:row :my/row* {:i ?i})) (?i :g/name "Zed"))"#, &[]),
    ])
    .await
}

/// A head gathers for each combination of the variables it holds outside a
/// gather. Nothing to count is `0`, as in a rule, and there is no greatest of
/// nothing.
#[dialog_common::test]
async fn it_gathers_for_each_of_the_other_variables() -> Result<()> {
    answer(&[
        (
            "(query (deduce (my:row :my/row* {:item ?i :tags (count ?t)})) (?i :g/name _) (?i :g/tag* ?t))",
            &[
                "{:item item:1 :tags 1}",
                "{:item item:2 :tags 2}",
                "{:item item:3 :tags 0}",
                "{:item item:4 :tags 0}",
            ],
        ),
        (
            "(query (deduce (my:row :my/row* {:item ?i :tags (count ?t)})) (?i :g/tag* _) (?i :g/tag* ?t))",
            &["{:item item:1 :tags 1}", "{:item item:2 :tags 2}"],
        ),
        (
            "(query (deduce (my:row :my/row* {:item ?i :last (max ?t)})) (?i :g/name _) (?i :g/tag* ?t))",
            &[r#"{:item item:1 :last "a"}"#, r#"{:item item:2 :last "b"}"#],
        ),
        (
            "(query (deduce (my:row :my/row* [?n (count ?i)])) (_ :g/name ?n) (?i :g/name ?n))",
            &[r#"["Oat" 3]"#, r#"["Rye" 1]"#],
        ),
        ("(query (deduce (my:row :my/row* {:n (count ?i)})) (?i :g/name _))", &["{:n 4}"]),
        (
            r#"(query (deduce (my:row :my/row* {:n (count ?i)})) (?i :g/name "Zed"))"#,
            &["{:n 0}"],
        ),
        (
            r#"(query (deduce (my:row :my/row* {:all (distinct ?i) :in [... {?p ?i}]})) (?i :g/name "Zed") (?i :g/pos ?p))"#,
            &["{:all #{} :in []}"],
        ),
        (r#"(query (deduce (my:row :my/row* {:n (max ?i)})) (?i :g/name "Zed"))"#, &[]),
        (
            "(query (deduce (my:row :my/row* {:most (max ?p) :least (min ?p) :names (distinct ?n)}))
               (?i :g/pos ?p) (?i :g/name ?n))",
            &[r#"{:most 3 :least 1 :names #{"Oat" "Rye"}}"#],
        ),
    ])
    .await
}

/// What a condition names of all that others find, `(?c = (count ?t))`, is said
/// in the head by its name or asked of by another condition, and a count that
/// the head says itself is the same select.
#[dialog_common::test]
async fn it_shows_and_asks_what_a_condition_counts() -> Result<()> {
    let counted = &[
        "{:item item:1 :tags 1}",
        "{:item item:2 :tags 2}",
        "{:item item:3 :tags 0}",
        "{:item item:4 :tags 0}",
    ];
    answer(&[
        (
            "(query (deduce (my:row :my/row* {:item ?i :tags ?c})) (?i :g/name _) (?i :g/tag* ?t) (?c = (count ?t)))",
            counted,
        ),
        (
            "(query (deduce (my:row :my/row* {:item ?i :tags ?c})) (?c = (count ?t)) (?i :g/tag* ?t) (?i :g/name _))",
            counted,
        ),
        (
            "(query (deduce (my:row :my/row* [?i ?c])) (?i :g/name _) (?i :g/tag* ?t) (?c = (count ?t)) (?c > 1))",
            &["[item:2 2]"],
        ),
        (
            "(query (deduce (my:row :my/row* [?i])) (?i :g/name _) (?i :g/tag* ?t) (?c = (count ?t)) (?c = 0))",
            &["[item:3]", "[item:4]"],
        ),
        // One more gathers in the head, of what the condition does not count.
        (
            "(query (deduce (my:row :my/row* [?i ?c (distinct ?p)]))
               (?i :g/name _) (?i :g/tag* ?t) (?c = (count ?t)) (?c < 2) (?i :g/pos ?p))",
            &["[item:1 1 #{2}]", "[item:3 0 #{3}]", "[item:4 0 #{3}]"],
        ),
        (
            "(query (deduce (my:row :my/row* {:n ?c})) (?i :g/name _) (?c = (count ?i)))",
            &["{:n 4}"],
        ),
    ])
    .await?;
    let mut notebook = held().await?;
    let mut said = |text: &str| -> Result<Vec<String>> {
        let laid = notebook.select(text)?.laid;
        Ok(laid.iter().map(|rule| rule.this().to_string()).collect())
    };
    let said_once = said("(query (deduce (my:row :my/row* [?i (count ?t)])) (?i :g/name _) (?i :g/tag* ?t))")?;
    let named = said("(query (deduce (my:row :my/row* [?i ?c])) (?i :g/name _) (?i :g/tag* ?t) (?c = (count ?t)))")?;
    assert!(!said_once.is_empty());
    assert_eq!(said_once, named);
    Ok(())
}

/// Nothing to count is `0`, so what is counted does not say what it is counted
/// for. A select that says it by nothing else is refused as a rule is, showing
/// the condition to add, and answers with it.
#[dialog_common::test]
async fn it_asks_for_a_condition_that_says_what_is_counted_for() -> Result<()> {
    let mut notebook = held().await?;
    for (head, premises, condition, rows) in [
        ("[?i (count ?t)]", "(?i :g/tag* ?t)", "(?i :g/tag* _)", 2),
        ("[?i (distinct ?t)]", "(?i :g/tag* ?t)", "(?i :g/tag* _)", 2),
        ("[?n (count ?i)]", "(?i :g/name ?n)", "(_ :g/name ?n)", 2),
        (
            "{:tag (option ?t) :n (count ?i)}",
            "(?i :g/name _) (?i :g/tag* (option ?t))",
            "(_ :g/tag* ?t)",
            2,
        ),
        (
            "{:n ?n :in [... {?p ?i}]}",
            "(?i :g/name ?n) (?i :g/pos ?p)",
            "(_ :g/name ?n)",
            2,
        ),
    ] {
        let why = refused(&mut notebook, &format!("(query (deduce (my:row :my/row* {head})) {premises})")).await?;
        let Error::Shape(ShapeError::Unrooted { line, .. }) = &why else {
            panic!("{head} {premises}: {why:?}");
        };
        assert_eq!(line, condition);
        let select = format!("(query (deduce (my:row :my/row* {head})) {line} {premises})");
        assert_eq!(notebook.submit(&select).await?.0.len(), rows, "{select}");
    }
    // There is a greatest only of what has one.
    let (rows, _) = notebook
        .submit("(query (deduce (my:row :my/row* [?i (max ?t)])) (?i :g/tag* ?t))")
        .await?;
    assert_eq!(rows.len(), 2);
    Ok(())
}

/// A select lists the rows a rule that says the same does, whatever its
/// conditions find several of beside them.
#[dialog_common::test]
async fn it_lists_the_rows_a_rule_does() -> Result<()> {
    let premises = "(?s :g/pos 1) (?s :g/in* ?i) (?i :g/pos ?p) (?i :g/name ?n)";
    for (row, beside) in [
        ("?n", ""),
        ("?n", "(?i :g/tag* _)"),
        ("?n", "(?i :g/tag* ?t)"),
        ("?t", "(?i :g/tag* ?t)"),
        ("[?n (count ?t)]", "(?i :g/tag* ?t)"),
    ] {
        let mut notebook = held().await?;
        notebook
            .submit(
                "(concept :g/in :the app.g/in :as entity)
                 (concept :out/rows :the app.out/rows :as any)
                 (assert (shelf:1 :g/in* item:1)) (assert (shelf:1 :g/in* item:2))
                 (assert (shelf:2 :g/in* item:3)) (assert (shelf:2 :g/in* item:4))
                 (assert (shelf:1 :g/pos 1)) (assert (shelf:2 :g/pos 1))
                 (assert (shelf:3 :g/pos 1))",
            )
            .await?;
        let list = format!("[... {{?p {row}}}]");
        let rule = format!("(rule (deduce (?s :out/rows {list})) {premises} {beside})");
        notebook.submit(&rule).await.context(rule.clone())?;
        let (by_rule, _) = notebook
            .submit("(query (deduce (my:row :my/row* [?s ?rows])) (?s :out/rows ?rows))")
            .await?;
        let select = format!("(query (deduce (my:row :my/row* [?s {list}])) {premises} {beside})");
        let (rows, _) = notebook.submit(&select).await.context(select.clone())?;
        assert!(rows.len() > 2, "{rows:?}");
        assert_eq!(rows, by_rule, "{select}");
    }
    Ok(())
}

/// A value that may be missing is marked, and its member or item is left out
/// where there is none. Gathered, none of them is `0` and `#{}`.
#[dialog_common::test]
async fn it_leaves_out_what_may_be_missing() -> Result<()> {
    answer(&[
        (
            "(query (deduce (my:row :my/row* {:item ?i :tag (option ?t)})) (?i :g/pos 3) (?i :g/tag* (option ?t)))",
            &["{:item item:3}", "{:item item:4}"],
        ),
        (
            "(query (deduce (my:row :my/row* [?i (option ?t)])) (?i :g/name _) (?i :g/tag* (option ?t)))",
            &[
                r#"[item:1 "a"]"#,
                r#"[item:2 "a"]"#,
                r#"[item:2 "b"]"#,
                "[item:3]",
                "[item:4]",
            ],
        ),
        (
            "(query (deduce (my:row :my/row* {:item ?i :n (count ?t) :tags (distinct ?t)}))
               (?i :g/name _) (?i :g/tag* (option ?t)))",
            &[
                r#"{:item item:1 :n 1 :tags #{"a"}}"#,
                r#"{:item item:2 :n 2 :tags #{"a" "b"}}"#,
                "{:item item:3 :n 0 :tags #{}}",
                "{:item item:4 :n 0 :tags #{}}",
            ],
        ),
        (
            "(query (deduce (my:row :my/row* {:tag (option ?t) :n (count ?i)}))
               (?o :g/name _) (?o :g/tag* (option ?t)) (?i :g/name _) (?i :g/tag* (option ?t)))",
            &["{:n 2}", r#"{:tag "a" :n 2}"#, r#"{:tag "b" :n 1}"#],
        ),
    ])
    .await?;
    let mut notebook = held().await?;
    let unmarked = "(query (deduce (my:row :my/row* {:tag ?t})) (?i :g/name _) (?i :g/tag (option ?t)))";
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
            "(query (deduce (my:row :my/row* [:ul ?n ... {?p [:li ?i]} :end])) (_ :g/name ?n) (?i :g/name ?n) (?i :g/pos ?p))",
            &[
                r#"[:ul "Oat" [:li item:1] [:li item:3] [:li item:4] :end]"#,
                r#"[:ul "Rye" [:li item:2] :end]"#,
            ],
        ),
        (
            "(query (deduce (my:row :my/row* {:n ?n :all [... {?p ?n}] :of (count ?i)})) (_ :g/name ?n) (?i :g/name ?n) (?i :g/pos ?p))",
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
            "(query (deduce (my:row :my/row* {:i ?i :n ?n})) (?i :g/name ?n) (?i :g/tag* ?t))",
            2,
        ),
        (
            "(select (?i :out/most (max ?t)) (?i :g/tag* ?t))",
            "(query (deduce (my:row :my/row* {:i ?i :most (max ?t)})) (?i :g/tag* ?t))",
            2,
        ),
        (
            "(select (?i :out/most (max ?t)) (?i :g/name _) (?i :g/tag* (option ?t)))",
            "(query (deduce (my:row :my/row* {:i ?i :most (max ?t)})) (?i :g/name _) (?i :g/tag* ?t))",
            2,
        ),
        (
            "(select (?i :out/row {:n (count ?t) :m (max ?p)}) (?i :g/pos (option ?p)) \
             (?i :g/name _) (?i :g/tag* ?t))",
            "(query (deduce (my:row :my/row* {:i ?i :row {:n (count ?t) :m (max ?p)}})) (?i :g/pos ?p) (?i :g/name _) \
             (?i :g/tag* ?t))",
            4,
        ),
        (
            "(select (?i :out/list [... {?t ?t}]) (?i :g/name _) (?i :g/tag* ?t))",
            "(query (deduce (my:row :my/row* {:i ?i :list [... {?t ?t}]})) (?i :g/name _) (?i :g/tag* ?t))",
            4,
        ),
        (
            "(select (?most :out/most (max ?t)) (?most :g/tag* ?t))",
            "(query (deduce (my:row :my/row* [?most (max ?t)])) (?most :g/tag* ?t))",
            2,
        ),
        (
            "(select (?i :out/all (count ?i)) (?i :g/tag* ?t))",
            "(query (deduce (my:row :my/row* {:all (count ?i)})) (?i :g/tag* ?t))",
            1,
        ),
        (
            "(select (?i :g/name ?n :g/tag* (option ?t)) (?i :g/pos _))",
            "(query (deduce (my:row :my/row* {:i ?i :n ?n :t (option ?t)})) \
             (?i :g/name ?n :g/tag* (option ?t)) (?i :g/pos _))",
            5,
        ),
        (
            r#"(select (item:1 :g/name "Oat") (item:1 :g/tag* "a"))"#,
            r#"(query (deduce (my:row :my/row* {:found true})) (item:1 :g/name "Oat") (item:1 :g/tag* "a"))"#,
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
        let select = format!("(query (deduce (my:row :my/row* [?n])) (item:1 :g/name ?n) {tie})");
        let (rows, _) = notebook.submit(&select).await?;
        assert_eq!(rows, [r#"["Oat"]"#], "{select}");
    }
    Ok(())
}

/// A gather of what the head says beside it is of one thing at a time, which
/// nobody means. It is refused as a rule's is, showing what to write.
#[dialog_common::test]
async fn it_refuses_a_gather_of_what_the_head_says_beside_it() -> Result<()> {
    let mut notebook = held().await?;
    for word in ["count", "distinct", "max", "min"] {
        for (head, more) in [
            (format!("[?n ({word} ?n)]"), String::new()),
            (format!("{{:n ?n :of {{:m ({word} ?n)}}}}"), String::new()),
            ("{:n ?n :of ?m}".into(), format!(" (?m = ({word} ?n))")),
        ] {
            let select = format!("(query (deduce (my:row :my/row* {head})) (?i :g/name ?n){more})");
            let why = refused(&mut notebook, &select).await?;
            let beside = matches!(&why, Error::Shape(ShapeError::Beside(_, of)) if of == "n");
            assert!(beside, "{select}: {why:?}");
        }
    }
    let written = "(query (deduce (my:row :my/row* [?n (count ?each)])) (?i :g/name ?n) (_ :g/name ?each))";
    let (rows, _) = notebook.submit(written).await?;
    assert_eq!(rows, [r#"["Oat" 2]"#, r#"["Rye" 2]"#]);
    Ok(())
}

/// Conditions that read nothing that is stored hold, and give an answer.
#[dialog_common::test]
async fn it_answers_what_its_conditions_say_by_themselves() -> Result<()> {
    answer(&[
        ("(query (deduce (my:row :my/row* [?x])) (?x = 3))", &["[3]"]),
        (r#"(query (deduce (my:row :my/row* [?x])) (?x = "s"))"#, &[r#"["s"]"#]),
        ("(query (deduce (my:row :my/row* [?x])) (item:9 = ?x))", &["[item:9]"]),
        (
            r#"(query (deduce (my:row :my/row* [?x ?y])) (?x = "s") (?y = ?x))"#,
            &[r#"["s" "s"]"#],
        ),
        (r#"(query (deduce (my:row :my/row* {:c (count ?x)})) (?x = "s"))"#, &["{:c 1}"]),
    ])
    .await
}

/// Selects of one head over other conditions are asked of other rules, one
/// after the other, in one document and kept live together: what one gathers
/// is none of the other's.
#[dialog_common::test]
async fn it_keeps_what_two_selects_gather_apart() -> Result<()> {
    for (word, tags, names) in [
        ("(count ?x)", "2", "1"),
        ("(distinct ?x)", r#"#{"a" "b"}"#, r#"#{"Rye"}"#),
        ("(max ?x)", r#""b""#, r#""Rye""#),
        ("(min ?x)", r#""a""#, r#""Rye""#),
        ("[... (distinct ?x)]", r#"["a" "b"]"#, r#"["Rye"]"#),
    ] {
        let asks = |read: &str| format!("(query (deduce (my:row :my/row* [?i {word}])) (?i :g/pos 1) (?i {read} ?x))");
        let both = [(asks(":g/tag*"), tags), (asks(":g/name"), names)];
        let both = both.map(|(select, held)| (select, format!("[item:2 {held}]")));
        let mut notebook = held().await?;
        let live = Live::new(notebook.branch.clone());
        let env = notebook.operator.clone();
        let mut standing = Vec::new();
        for (select, _) in &both {
            standing.push(live.standing(notebook.select(select)?)?);
        }
        for (standing, (select, expected)) in standing.iter_mut().zip(&both) {
            let answers = standing.poll(&env).await?.context("a first answer")?;
            let rows: Vec<String> = answers.iter().map(ToString::to_string).collect();
            assert_eq!(rows, std::slice::from_ref(expected), "live: {select}");
        }
        for (select, expected) in &both {
            let (rows, warnings) = notebook.submit(select).await?;
            assert_eq!(rows, std::slice::from_ref(expected), "{select}");
            assert!(warnings.is_empty(), "{select}: {warnings:?}");
        }
        let text = format!("{} {}", both[0].0, both[1].0);
        let (rows, _) = held().await?.submit(&text).await?;
        let mut expected = both.map(|(_, expected)| expected);
        expected.sort();
        assert_eq!(rows, expected, "{text}");
    }
    Ok(())
}

/// Two lists of the same values, one of the entries and one of the values,
/// are two, in one document and one after the other, and neither says
/// anything of the other.
#[dialog_common::test]
async fn it_keeps_two_lists_of_one_read_apart() -> Result<()> {
    let entries = ("(query (deduce (my:row :my/row* [... {?t ?t}])) (?i :g/tag* ?t))", r#"["a" "a" "b"]"#);
    let values = (
        "(query (deduce (my:row :my/row* [... (distinct ?t)])) (?i :g/tag* ?t))",
        r#"["a" "b"]"#,
    );
    for (one, other) in [(entries, values), (values, entries)] {
        let mut notebook = held().await?;
        for _ in 0..2 {
            for (select, row) in [one, other] {
                let (rows, warnings) = notebook.submit(select).await?;
                assert_eq!(rows, [row], "{select}");
                assert!(warnings.is_empty(), "{select}: {warnings:?}");
            }
        }
        let both = format!("{} {}", one.0, other.0);
        let (rows, warnings) = held().await?.submit(&both).await?;
        // The notebook gives the rows of a document sorted.
        assert_eq!(rows, [entries.1, values.1], "{both}");
        assert!(warnings.is_empty(), "{both}: {warnings:?}");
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
        ("(query (deduce (my:row :my/row* #{?n})) (?i :g/name ?n))", "is a set"),
        ("(query (deduce (my:row :my/row* {:x _})) (?i :g/name _))", "`_` is no value"),
        ("(query (deduce (my:row :my/row* {:x ?z})) (?i :g/name _))", "says ?z"),
        (
            "(query (deduce (my:row :my/row* [{:x ?i :x 1}])) (?i :g/name _))",
            "says the key :x twice",
        ),
        (
            r#"(query (deduce (my:row :my/row* {:x ?i "x" 1})) (?i :g/name _))"#,
            r#"says the key "x" twice"#,
        ),
        (
            "(query (deduce (my:row :my/row* {:x ?t})) (?i :g/name _) (unless (?i :g/tag* ?t)))",
            "says ?t",
        ),
        ("(query (deduce (my:row :my/row* {:x (text ?n)})) (?i :g/name ?n))", "holds (text ?n)"),
        (
            "(query (deduce (my:row :my/row* {:x (max ?t)})) (?i :g/name _) (?i :g/tag* (option ?t)))",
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
        let every = "(?i :g/tag* ?t)";
        let before = notebook.submit(every).await?.0;
        let selected = notebook.submit(&format!("{fact}")).await?.0;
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
        "(query (deduce (my:row :my/row* {:query :tags :item ?i :tag ?t})) (?i :g/name _) (?i :g/tag* ?t))",
        "(query (deduce (my:row :my/row* [?n (count ?i)])) (_ :g/name ?n) (?i :g/name ?n))",
        "(query (deduce (my:row :my/row* {:item ?i :n (count ?t)})) (?i :g/name _) (?i :g/tag* (option ?t)))",
        "(query (deduce (my:row :my/row* {:most (max ?t)})) (?i :g/name _) (?i :g/tag* ?t))",
        "(query (deduce (my:row :my/row* [... {?p ?i}])) (?i :g/name _) (?i :g/pos ?p))",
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
    let (rows, _) = notebook.submit("(?i :g/name _)").await?;
    assert_eq!(rows.len(), 4);

    let mut notebook = held().await?;
    let new = macros("(query (deduce (my:row :my/row* {:item ?i :name ?n})) (?i :g/name ?n) (?i :g/tag* ?tag))");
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
            let why = refused(&mut notebook, &format!("(query (deduce (my:row :my/row* {bare})) {premise})")).await?;
            assert!(
                matches!(&why, Error::Unquoted(said) if said == name),
                "{bare}: {why:?}"
            );
            let quoted = head.replace("NAME", &format!("'{name}"));
            let (rows, _) = notebook
                .submit(&format!("(query (deduce (my:row :my/row* {quoted})) {premise})"))
                .await?;
            assert!(!rows.is_empty(), "{quoted}");
            for row in &rows {
                assert!(row.contains(&format!("'{name}")), "{quoted}: {row}");
            }
        }
    }
    Ok(())
}
