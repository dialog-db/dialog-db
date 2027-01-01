//! A variable read from a relation typed `any` is narrowed, by inference,
//! to the type of the field it is sent, asserted or concluded into (the
//! maintainer, 2026-12-14: "inference should narrow down any to a type it
//! will be sent to"; the calls table of `design/notation-integration.md`).
//! The read is then typed, and the engine reads a typed variable only
//! where the stored value is of its type: a value of another type is no
//! match, so nothing of it is drawn, sent, posted or concluded. A number is
//! read as the engine reads a number under a number type
//! (`dialog_query::Type::view`): a natural read as a float is that float,
//! a fraction read as a natural or an integer is floored, and a negative is
//! no natural. Two writes that ask types no value is of both are refused,
//! `Error::Mistyped`, naming both. Before, the read was untyped: every
//! value was sent, and the post refused, or the head stored a value of
//! another type than its claim's.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A relation typed `any` holding a value of each type, one a subject,
/// and a command and a relation of each type to send or write it into.
const HELD: &str = r#"
(concept :app/page :the demo.app/page :as {:html any})
(concept :got/v :the demo.got/v :as any)
(concept :seen/v :the demo.seen/v :as any)
(concept :app/t :the demo.app/t :as {:v text})
(concept :app/n :the demo.app/n :as {:v natural})
(concept :app/i :the demo.app/i :as {:v integer})
(concept :app/f :the demo.app/f :as {:v float})
(concept :app/e :the demo.app/e :as {:v entity})
(concept :app/r :the demo.app/r :as {:v text :at natural})
(concept :board/txt :the demo.board/txt :as text)
(concept :board/num :the demo.board/num :as natural)
(concept :board/ded :the demo.board/ded :as text)
(concept :board/flt :the demo.board/flt :as float)"#;

/// The values [`HELD`]'s `any` relation holds, a subject each.
const VALUES: &str = r#"
(assert (x:1 :got/v "hello"))
(assert (x:2 :got/v 5))
(assert (x:3 :got/v -3))
(assert (x:4 :got/v 2.5))
(assert (x:5 :got/v true))
(assert (x:6 :got/v app:ent))"#;

/// The refusals of `document` checked whole after [`HELD`].
fn refusals(document: &str) -> Vec<Error> {
    let analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&analyzer, &format!("{HELD}\n{document}"));
    checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`HELD`] and [`VALUES`].
async fn held() -> Result<Notebook> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    let (_, said) = notebook.submit(HELD).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (_, said) = notebook.submit(VALUES).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    Ok(notebook)
}

/// A view whose button sends what `?v`, read from the `any` relation, is
/// into a field of each type is checked, draws a page only for a subject
/// whose value the field's type reads, fires the send, has its post
/// accepted, and reads back as the command's value: nothing of another
/// type is drawn, sent or stored. The markup and the command are records,
/// which keep a number in one band (`decode_number`), so a whole float
/// read as a float is drawn, posted and received as the whole number it
/// is: `5`, not `5.0`.
#[dialog_common::test]
async fn it_narrows_a_read_of_any_to_the_field_it_is_sent_into() -> Result<()> {
    for (send, drawn, posted) in [
        (
            "(:app/t! {:v ?v})",
            vec!["x:1"],
            vec![r#"(:app/t! {:v "hello"})"#],
        ),
        (
            "(:app/e! {:v ?v})",
            vec!["x:6"],
            vec!["(:app/e! {:v app:ent})"],
        ),
        (
            "(:app/r! {:v ?v :at 1})",
            vec!["x:1"],
            vec![r#"(:app/r! {:at 1 :v "hello"})"#],
        ),
        (
            "(:app/n! {:v ?v})",
            vec!["x:2", "x:4"],
            vec!["(:app/n! {:v 5})", "(:app/n! {:v 2})"],
        ),
        (
            "(:app/i! {:v ?v})",
            vec!["x:2", "x:3", "x:4"],
            vec!["(:app/i! {:v 5})", "(:app/i! {:v -3})", "(:app/i! {:v 2})"],
        ),
        (
            "(:app/f! {:v ?v})",
            vec!["x:2", "x:3", "x:4"],
            vec![
                "(:app/f! {:v 5})",
                "(:app/f! {:v -3})",
                "(:app/f! {:v 2.5})",
            ],
        ),
    ] {
        let view = format!(
            "(view/html (?p :app/page [:button {{:onclick {send}}} \"go\"]) (?p :got/v ?v))"
        );
        let refused = refusals(&view);
        assert!(refused.is_empty(), "{send}: {refused:?}");
        let mut notebook = held().await?;
        let (_, said) = notebook.submit(&view).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{send}: {said:?}"
        );
        // A command is kept in the channel for its tick only: a rule
        // receiving it keeps what it was sent.
        let received = format!(
            "(induce {{:when #{{(?i {}}} :assert #{{(?i :seen/v ?v)}}}})",
            &send[1..]
        );
        let (_, said) = notebook.submit(&received).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{received}: {said:?}"
        );
        let (rows, _) = notebook.submit("(select (?p :app/page ?h))").await?;
        let subjects: Vec<&str> = ["x:1", "x:2", "x:3", "x:4", "x:5", "x:6"]
            .into_iter()
            .filter(|subject| {
                rows.iter()
                    .any(|row| row.starts_with(&format!("({subject} ")))
            })
            .collect();
        assert_eq!(subjects, drawn, "{send}: {rows:?}");
        for (subject, expected) in drawn.iter().zip(&posted) {
            let mut page = notebook
                .page(
                    &format!("(select ({subject} :app/page {{:html ?h}}))"),
                    dialog_html::StringHost::default(),
                )
                .await?;
            notebook.frame(&mut page).await?;
            let sent = page
                .html
                .fired(&dialog_html::Fired {
                    binding: 0,
                    data: Vec::new(),
                    command: None,
                })?
                .text()?;
            assert_eq!(&sent, expected, "{send} at {subject}");
            let (_, said) = notebook.submit(&sent).await?;
            assert!(said.is_empty(), "{sent}: {said:?}");
        }
        let (mut stored, _) = notebook.submit("(select (?i :seen/v ?v))").await?;
        stored.sort();
        let mut values: Vec<String> = posted
            .iter()
            .map(|post| {
                let value = post.rsplit(":v ").next().unwrap_or_default();
                format!("v: {}", value.trim_end_matches(')').trim_end_matches('}'))
            })
            .collect();
        values.sort();
        let seen: Vec<String> = stored
            .iter()
            .map(|row| {
                let value = row.rsplit(":seen/v ").next().unwrap_or_default();
                format!("v: {}", value.trim_end_matches(')'))
            })
            .collect();
        let mut seen = seen;
        seen.sort();
        assert_eq!(seen, values, "{send}: {stored:?}");
    }
    Ok(())
}

/// A rule's head, an inductive rule's and a deduction's, narrows what it
/// writes of the `any` relation to its claim's type: only the text is
/// concluded into a text relation, only the numbers a natural reads into a
/// natural one, and nothing of another type is stored.
#[dialog_common::test]
async fn it_narrows_a_read_of_any_to_the_head_it_concludes() -> Result<()> {
    for (rule, read, expected) in [
        (
            "(induce {:when   #{(?p :got/v ?v) (unless (?p :board/txt _))}
                      :assert #{(?p :board/txt ?v)}})",
            "(select (?p :board/txt ?v))",
            vec![r#"(x:1 :board/txt "hello")"#],
        ),
        (
            "(rule (deduce (?p :board/ded ?v)) (?p :got/v ?v))",
            "(select (?p :board/ded ?v))",
            vec![r#"(x:1 :board/ded "hello")"#],
        ),
        (
            "(rule (deduce (?p :board/num ?v)) (?p :got/v ?v))",
            "(select (?p :board/num ?v))",
            vec!["(x:2 :board/num 5)", "(x:4 :board/num 2)"],
        ),
        (
            "(induce {:when   #{(?p :got/v ?v) (unless (?p :board/flt _))}
                      :assert #{(?p :board/flt ?v)}})",
            "(select (?p :board/flt ?v))",
            vec![
                "(x:2 :board/flt 5.0)",
                "(x:3 :board/flt -3.0)",
                "(x:4 :board/flt 2.5)",
            ],
        ),
    ] {
        let refused = refusals(rule);
        assert!(refused.is_empty(), "{rule}: {refused:?}");
        let mut notebook = held().await?;
        let (_, said) = notebook.submit(rule).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{rule}: {said:?}"
        );
        let (mut rows, _) = notebook.submit(read).await?;
        rows.sort();
        assert_eq!(rows, expected, "{rule}");
    }
    Ok(())
}

/// One variable read from the `any` relation and asked to be of two types
/// no value is of both, text and a natural, or a natural and a float, is
/// refused at the check, `Error::Mistyped`, naming both; a natural and an
/// integer are both asked of a natural, and accepted. So are
/// the facts of one rule, deduced or written.
#[dialog_common::test]
fn it_refuses_two_demands_no_value_meets() {
    let two = |first: &str, second: &str| {
        format!(
            "(view/html (?p :app/page [:div [:button {{:onclick {first}}} \"a\"] \
             [:button {{:onclick {second}}} \"b\"]]) (?p :got/v ?v))"
        )
    };
    for (document, declared, bound) in [
        (
            two("(:app/t! {:v ?v})", "(:app/n! {:v ?v})"),
            "natural",
            "text",
        ),
        (
            two("(:app/n! {:v ?v})", "(:app/f! {:v ?v})"),
            "float",
            "natural",
        ),
        (
            "(induce {:when #{(?p :got/v ?v)} :assert #{(?p :board/txt ?v) (?p :board/num ?v)}})"
                .to_string(),
            "",
            "",
        ),
        (
            "(rule (deduce (?p :board/txt ?v)) (deduce (?p :board/num ?v)) (?p :got/v ?v))"
                .to_string(),
            "",
            "",
        ),
    ] {
        let refused = refusals(&document);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.variable == "?v"
                    && (declared.is_empty() || mistyped.declared == declared)
                    && mistyped.bound.starts_with(bound)),
            "{document}: {refused:?}"
        );
    }
    let refused = refusals(&two("(:app/n! {:v ?v})", "(:app/i! {:v ?v})"));
    assert!(refused.is_empty(), "{refused:?}");
}

/// A read of `any` reaches what it is written into through variables
/// `=` renames it to, `(?w = ?v)`, either way round and through as many
/// as there are, and is narrowed as if the write named it itself: a
/// rule's head concludes, and a view draws and sends, only the values
/// the field's type reads. Two writes through renamings that ask types
/// no value is of both are refused, `Error::Mistyped`. Before, the
/// renamed read was untyped: every value was concluded or drawn, and the
/// post of a value of another type was refused.
#[dialog_common::test]
async fn it_narrows_a_read_of_any_through_every_renaming() -> Result<()> {
    for (rule, read, expected) in [
        (
            "(rule (deduce (?p :board/num ?w)) (?p :got/v ?v) (?w = ?v))",
            "(select (?p :board/num ?v))",
            vec!["(x:2 :board/num 5)", "(x:4 :board/num 2)"],
        ),
        (
            "(induce {:when   #{(?p :got/v ?v)
                                (?v = ?u)
                                (?w = ?u)
                                (unless (?p :board/txt _))}
                      :assert #{(?p :board/txt ?w)}})",
            "(select (?p :board/txt ?v))",
            vec![r#"(x:1 :board/txt "hello")"#],
        ),
    ] {
        let refused = refusals(rule);
        assert!(refused.is_empty(), "{rule}: {refused:?}");
        let mut notebook = held().await?;
        let (_, said) = notebook.submit(rule).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{rule}: {said:?}"
        );
        let (mut rows, _) = notebook.submit(read).await?;
        rows.sort();
        assert_eq!(rows, expected, "{rule}");
    }
    let view = "(view/html (?p :app/page [:button {:onclick (:app/t! {:v ?w})} \"go\"]) \
                (?p :got/v ?v) (?u = ?v) (?w = ?u))";
    let refused = refusals(view);
    assert!(refused.is_empty(), "{refused:?}");
    let mut notebook = held().await?;
    let (_, said) = notebook.submit(view).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (rows, _) = notebook.submit("(select (?p :app/page ?h))").await?;
    assert!(
        matches!(rows.as_slice(), [row] if row.starts_with("(x:1 ")),
        "only the text is drawn: {rows:?}"
    );
    let refused = refusals(
        "(induce {:when #{(?p :got/v ?v) (?w = ?v)} :assert #{(?p :board/txt ?v) (?p :board/num ?w)}})",
    );
    assert!(
        matches!(refused.as_slice(), [Error::Mistyped(_)]),
        "{refused:?}"
    );
    Ok(())
}

/// Records under claims that say nothing of their members, or of one deeper,
/// and claims of records to write what a pattern takes out of them into.
const RECORDS: &str = r#"
(concept :any/v :the demo.any/v :as any)
(concept :any/in :the demo.any/in :as {:r any})
(concept :any/odd :the demo.any/odd :as any)
(assert (x:1 :any/odd* {:a 1}))
(concept :any/by :the demo.any.by :as {text any})
(concept :any/whole :the demo.any/whole :as any)
(rule (deduce (?x :any/whole* ?v)) (?x :any/v* ?v))
(concept :any/inner :the demo.any/inner :as {:r any})
(rule (deduce (?x :any/inner* {:r ?v})) (?x :any/v* ?v))
(concept :out/t :the demo.out/t :as {:v text})
(concept :out/r :the demo.out/o :as {:v (option text)})
(concept :out/o :the demo.out/none :as text)
(concept :out/n :the demo.out/n :as {:v natural})
(concept :out/two :the demo.out/two :as {:v text :w natural})
(concept :out/k :the demo.out/k :as {:v keyword})
(concept :do/copy :the demo.do/copy :as {:on entity})
(assert (x:1 :any/v* {:a "t"})) (assert (x:1 :any/v* {:a 1})) (assert (x:1 :any/v* {:a :zz}))
(assert (x:1 :any/v* {:b "only b"})) (assert (x:1 :any/v* "word"))
(assert (x:1 :any/v* {:a "p" :b 2})) (assert (x:1 :any/v* {:a 3 :b "q"}))
(assert (x:1 :any/v* {:r {:a "deep"}})) (assert (x:1 :any/v* {:r {:a 4}}))
(assert (x:1 :any/v* [:w "listed"])) (assert (x:1 :any/v* [:w 5]))
(assert (x:1 :any/in* {:r {:a "in"}})) (assert (x:1 :any/in* {:r {:a 6}}))
(assert (x:1 :any/by* {"k" {:a "kept"}})) (assert (x:1 :any/by* {"l" {:a 7}}))"#;

/// A variable a pattern takes out of a value of `any` is narrowed to where it
/// is written as one read alone is, however deep the pattern is and whatever
/// it is written into: from a claim of `any`, from a member or an entry of
/// one, through a concept with no claim that gives the record whole, by an
/// equality, and as the source of a `coalesce`. A
/// value of another type is no match, so it is neither concluded nor stored
/// nor reported.
#[dialog_common::test]
async fn it_narrows_what_a_pattern_takes_out_of_any() -> Result<()> {
    for (read, write, expected) in [
        (
            "(?x :any/v* {:a ?a})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "p"}"#, r#"{:v "t"}"#],
        ),
        (
            "(?x :any/v* {:a ?b}) (?a = ?b)",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "p"}"#, r#"{:v "t"}"#],
        ),
        (
            "(?x :any/v* {:a ?a})",
            "(?x :out/n* {:v ?a})",
            vec!["{:v 1}", "{:v 3}"],
        ),
        (
            "(?x :any/v* {:a ?a :b ?b})",
            "(?x :out/two* {:v ?a :w ?b})",
            vec![r#"{:v "p" :w 2}"#],
        ),
        (
            "(?x :any/whole* {:a ?a})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "p"}"#, r#"{:v "t"}"#],
        ),
        (
            "(?x :any/v* {:r {:a ?a}})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "deep"}"#],
        ),
        (
            "(?x :any/in* {:r {:a ?a}})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "in"}"#],
        ),
        (
            "(?x :any/inner* {:r {:a ?a}})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "p"}"#, r#"{:v "t"}"#],
        ),
        (
            "(?x :any/v* [:w ?a])",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "listed"}"#],
        ),
        (
            "(?x :any/odd* {:a (option ?a)})",
            "(?x :out/r* {:v (option ?a)})",
            vec![],
        ),
        (
            // An equality compares the value whole, `{:a "p" :b 2}` is none.
            "(?x :any/v* ?w) (?w = {:a ?a})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "t"}"#],
        ),
        (
            "([:w ?a] = ?w) (?x :any/v* ?w)",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "listed"}"#],
        ),
        (
            "(?x :any/v* {:a (option ?u)}) ({:source ?u :fallback \"f\"} coalesce ?a)",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "f"}"#, r#"{:v "p"}"#, r#"{:v "t"}"#],
        ),
        (
            "(?x :any/v* {:r ?w}) (?w = {:a ?a})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "deep"}"#],
        ),
        (
            "(?x :any/by* {?k {:a ?a}})",
            "(?x :out/t* {:v ?a})",
            vec![r#"{:v "kept"}"#],
        ),
        (
            "(?x :any/v* {:a ?a})",
            "(?x :out/k* {:v ?a})",
            vec!["{:v :zz}"],
        ),
        (
            "(?x :any/v* {:a (option ?a)})",
            "(?x :out/r* {:v (option ?a)})",
            // A record with no `:a` keeps its row; one of another type has none.
            vec![r#"{:v "p"}"#, r#"{:v "t"}"#, "{}"],
        ),
    ] {
        let out = write.split_whitespace().nth(1).expect("a relation");
        for rule in [
            format!("(rule (deduce {write}) {read})"),
            format!("(induce {{:when #{{(_ :do/copy! {{:on ?x}}) {read}}} :assert #{{{write}}}}})"),
            format!("(rule (_ :do/copy! {{:on ?x}}) @name :demo.do/run {read} (assert {write}))"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(RECORDS).await?;
            let (_, said) = notebook.submit(&rule).await?;
            assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
            notebook
                .submit("(assert (d:1 :do/copy! {:on x:1}))")
                .await?;
            let (mut rows, _) = notebook.submit(&format!("(select (x:1 {out} ?v))")).await?;
            rows.sort();
            let expected: Vec<String> = expected
                .iter()
                .map(|value| format!("(x:1 {out} {value})"))
                .collect();
            assert_eq!(rows, expected, "{rule}");
        }
    }
    Ok(())
}

/// What a `coalesce` takes its fallback from, each a value of `any`: read
/// alone, by two reads tied, taken out by a pattern or by an equality, and each
/// renamed.
const FALLBACKS: [&str; 7] = [
    "(?x :any/one* ?f) (?x :any/two* ?g) (?f = ?g)",
    "(?x :any/one* ?f)",
    "(?x :any/one* ?g) (?f = ?g)",
    "(?x :any/odd* {:a ?f})",
    "(?x :any/odd* {:a ?g}) (?f = ?g)",
    "(?x :any/odd* ?w) (?w = {:a ?f})",
    "(?x :any/odd* ?w) (?w = {:a ?g}) (?g = ?f)",
];

/// Four subjects: `x:1` and `x:3` with no source, `x:2` and `x:4` with one.
/// The fallback is no text of the first two, and one of the last two.
const FALLING: &str = r#"
(concept :any/one :the demo.any/one :as any)
(concept :any/two :the demo.any/one :as any)
(concept :any/odd :the demo.any/odd :as any)
(concept :out/o :the demo.out/none :as text)
(concept :out/t :the demo.out/t :as {:v text})
(concept :do/copy :the demo.do/copy :as {:on entity})
(assert (x:1 :any/one* 1)) (assert (x:1 :any/odd* {:a 1}))
(assert (x:2 :any/one* 1)) (assert (x:2 :any/odd* {:a 1})) (assert (x:2 :out/o "here"))
(assert (x:3 :any/one* "f")) (assert (x:3 :any/odd* {:a "f"}))
(assert (x:4 :any/one* "f")) (assert (x:4 :any/odd* {:a "f"})) (assert (x:4 :out/o "here"))"#;

/// What a `coalesce` gives is judged by what it gives in each row (#1640). A
/// fallback of another type than the claim's takes no row away whose source
/// is there, and gives none where the source is missing: nothing is concluded
/// or stored. However the fallback is read, and through a second `coalesce`.
#[dialog_common::test]
async fn it_judges_a_fallback_only_where_the_source_is_missing() -> Result<()> {
    let write = "(?x :out/t* {:v ?a})";
    for read in FALLBACKS {
        for coalesce in [
            "(?x :out/o (option ?u)) ({:source ?u :fallback ?f} coalesce ?a)",
            "(?x :out/o (option ?u)) ({:source ?u :fallback ?f} coalesce ?b) (?a = ?b)",
            "(?x :out/o (option ?u)) (?x :none/o (option ?n)) \
             ({:source ?n :fallback ?f} coalesce ?m) ({:source ?u :fallback ?m} coalesce ?a)",
        ] {
            let body = format!("{read} {coalesce}");
            for rule in [
                format!("(deduce {{:when #{{{body}}} :assert #{{{write}}}}})"),
                format!(
                    "(induce {{:when #{{{body} (unless (?x :out/t* _))}} :assert #{{{write}}}}})"
                ),
                format!(
                    "(rule (_ :do/copy! {{:on ?x}}) @name :demo.do/run {body} (assert {write}))"
                ),
            ] {
                let mut notebook = Notebook::open().await?;
                notebook
                    .submit("(concept :none/o :the demo.none/o :as text)")
                    .await?;
                notebook.submit(FALLING).await?;
                notebook.submit(&rule).await?;
                notebook
                    .submit(
                        "(assert (d:1 :do/copy! {:on x:1})) (assert (d:2 :do/copy! {:on x:2}))
                         (assert (d:3 :do/copy! {:on x:3})) (assert (d:4 :do/copy! {:on x:4}))",
                    )
                    .await?;
                let (rows, _) = notebook.submit("(select (?x :out/t* ?v))").await?;
                assert_eq!(
                    rows,
                    [
                        r#"(x:2 :out/t* {:v "here"})"#,
                        r#"(x:3 :out/t* {:v "f"})"#,
                        r#"(x:4 :out/t* {:v "here"})"#,
                    ],
                    "{rule}"
                );
            }
        }
    }
    Ok(())
}

/// A standing read follows the same: a source written gives the row its
/// fallback could not, and one taken back takes it away again.
#[dialog_common::test]
async fn it_judges_a_fallback_in_a_standing_read() -> Result<()> {
    for read in FALLBACKS {
        let mut notebook = Notebook::open().await?;
        notebook.submit(FALLING).await?;
        notebook
            .submit(&format!(
                "(rule (deduce (?x :out/t* {{:v ?a}})) {read} (?x :out/o (option ?u)) \
                 ({{:source ?u :fallback ?f}} coalesce ?a))"
            ))
            .await?;
        let query = notebook.select("(select (?x :out/t* ?v))")?;
        let _standing =
            dialog_notation::live::Live::new(notebook.branch.clone()).standing(&query)?;
        let mut live = notebook.branch.subscribe(query.select.clone());
        for (write, asserted, retracted) in [
            ("", 3, 0),
            ("(assert (x:1 :out/o \"late\"))", 1, 0),
            ("(retract (x:1 :out/o \"late\"))", 0, 1),
            ("(retract (x:4 :out/o \"here\"))", 1, 1),
        ] {
            notebook.submit(write).await?;
            let delta = live.poll(&notebook.operator).await?;
            let delta = delta.ok_or_else(|| anyhow::anyhow!("{read} {write}: no change"))?;
            let changed = (delta.asserted.len(), delta.retracted.len());
            assert_eq!(changed, (asserted, retracted), "{read} {write}");
        }
    }
    Ok(())
}

/// A fallback is read into the claim's type as any read of `any` is: a
/// natural into a float is that float, a negative into a natural is none.
#[dialog_common::test]
async fn it_reads_a_number_a_fallback_gives_as_one_read_alone() -> Result<()> {
    for kind in ["natural", "integer", "float", "keyword", "text"] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                r#"(concept :any/one :the demo.any/one :as any) (concept :no/o :the demo.no/o :as {kind})
                   (concept :out/a :the demo.out/a :as {kind}) (concept :out/b :the demo.out/b :as {kind})
                   (assert (x:1 :any/one* 3)) (assert (x:2 :any/one* -3))
                   (assert (x:3 :any/one* 2.5)) (assert (x:4 :any/one* "t"))
                   (assert (x:5 :any/one* :kw)) (assert (x:6 :any/one* {{:a 1}}))
                   (assert (x:7 :any/one* 0.1))
                   (induce {{:when #{{(?x :any/one* ?f) (unless (?x :out/a* _))}}
                            :assert #{{(?x :out/a* ?f)}}}})
                   (induce {{:when #{{(?x :any/one* ?f) (?x :no/o (option ?u))
                                    ({{:source ?u :fallback ?f}} coalesce ?a)
                                    (unless (?x :out/b* _))}}
                            :assert #{{(?x :out/b* ?a)}}}})"#
            ))
            .await?;
        let (alone, _) = notebook.submit("(select (?x :out/a* ?v))").await?;
        let (given, _) = notebook.submit("(select (?x :out/b* ?v))").await?;
        let given: Vec<String> = given
            .iter()
            .map(|row| row.replace("out/b", "out/a"))
            .collect();
        assert!(!alone.is_empty(), "{kind}");
        assert_eq!(given, alone, "{kind}");
    }
    Ok(())
}

/// The type is said of what a `coalesce` gives only where its fallback may be
/// of another: under a claim of `any`, or with a fallback a claim types, by a
/// read or by an equality, the rule is the one it was.
#[dialog_common::test]
fn it_types_what_a_coalesce_gives_only_where_its_fallback_may_not_fit() -> Result<()> {
    let identity = |into: &str, read: &str| -> Result<String> {
        let text = format!(
            "(concept :any/odd :the demo.any/odd :as any) (concept :out/o :the demo.out/none :as text)
             (concept :ty/t :the demo.ty/t :as {{:a text}}) (concept :out/t :the demo.out/t :as {{:v {into}}})
             (rule (deduce (?x :out/t* {{:v ?a}})) {read} (?x :out/o (option ?u))
               ({{:source ?u :fallback ?f}} coalesce ?a))"
        );
        let checked = check(&Analyzer::new()?, &text);
        assert_eq!(checked.refusals().next(), None, "{text}");
        checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("{text} is a rule"))
    };
    let open = "(?x :any/odd* {:a ?f})";
    assert_ne!(identity("text", open)?, identity("any", open)?);
    for typed in [
        "(?x :ty/t* {:a ?f})",
        "(?x :ty/t* ?w) (?w = {:a ?f})",
        "(?x :ty/t* {:a ?t}) ({:first ?t :second \"!\"} text-concatenate ?f)",
        "(?x :any/odd* ?t) ({:first ?t :second \"!\"} text-concatenate ?f)",
    ] {
        assert_eq!(identity("text", typed)?, identity("any", typed)?, "{typed}");
    }
    Ok(())
}

/// A member a pattern takes out of a value of `any` is narrowed alike where the
/// record it is given to is written out in the head and where an equality ties
/// it (#1576).
#[dialog_common::test]
async fn it_narrows_the_members_of_a_record_tied_by_an_equality() -> Result<()> {
    let mut wrong = Vec::new();
    for read in [
        "(?x :any/v* {:a ?a})",
        "(?x :any/v* ?w) (?w = {:a ?a})",
        "(?x :any/v* ?w) ({:a ?a} = ?w)",
    ] {
        let mut first = None;
        let typed = read.replace("?a", "(text ?a)");
        for rule in [
            format!("(rule (deduce (?x :out/t* {{:v ?a}})) {read})"),
            // The type written by the author, as a refusal says to.
            format!("(rule (deduce (?x :out/t* ?r)) {typed} (?r = {{:v ?a}}))"),
            format!("(rule (deduce (?x :out/t* ?r)) {read} (?r = {{:v ?a}}))"),
            format!("(rule (deduce (?x :out/t* ?r)) ({{:v ?a}} = ?r) {read})"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(RECORDS).await?;
            if let Err(error) = notebook.submit(&rule).await {
                wrong.push(format!("{rule}: {error:#}"));
                continue;
            }
            let (rows, _) = notebook.submit("(select (?x :out/t* ?v))").await?;
            let texts = !rows.is_empty() && rows.iter().all(|row| row.contains("{:v \""));
            if !texts || *first.get_or_insert_with(|| rows.clone()) != rows {
                wrong.push(format!("{rule}: {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // What is taken out with a wider type already is not narrowed.
    let mut notebook = Notebook::open().await?;
    notebook.submit(RECORDS).await?;
    notebook
        .submit("(concept :ty/n :the demo.ty/n :as {:a integer}) (concept :out/n8 :the demo.out/n8 :as {:v natural})")
        .await?;
    let rule = "(rule (deduce (?x :out/n8* ?r)) (?x :ty/n* ?w) (?w = {:a ?a}) (?r = {:v ?a}))";
    let error = notebook.submit(rule).await.expect_err(rule);
    assert!(
        matches!(
            error.downcast_ref::<dialog_notation::Error>(),
            Some(dialog_notation::Error::Mistyped(_))
        ),
        "{error:#}"
    );
    Ok(())
}

/// A rule narrowed is the rule that writes the type itself, and one that takes
/// apart what a claim types is the rule it was: no type is added to it.
#[dialog_common::test]
fn it_makes_one_rule_of_a_type_inferred_and_a_type_written() -> Result<()> {
    let identity = |rule: &str| -> Result<String> {
        let text = format!("{RECORDS} (concept :ty/t :the demo.ty/t :as {{:a text}}) {rule}");
        let checked = check(&Analyzer::new()?, &text);
        assert_eq!(checked.refusals().next(), None, "{rule}");
        checked
            .steps()
            .iter()
            .rev()
            .find_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("{rule} is a rule"))
    };
    for (inferred, written) in [
        ("(?x :any/v* {:a ?a})", "(?x :any/v* {:a (text ?a)})"),
        (
            "(?x :any/v* ?w) (?w = {:a ?a})",
            "(?x :any/v* ?w) (?w = {:a (text ?a)})",
        ),
    ] {
        let rule = |read: &str| identity(&format!("(rule (deduce (?x :out/t* {{:v ?a}})) {read})"));
        assert_eq!(rule(inferred)?, rule(written)?, "{inferred}");
    }
    let typed = "(?x :ty/t* ?w) (?w = {:a ?a})";
    let asked = identity(&format!("(rule (deduce (?x :out/t* {{:v ?a}})) {typed})"))?;
    let named = identity(&format!(
        "(rule (deduce (?x :out/t* {{:v ?a}})) {})",
        typed.replace("?a", "(text ?a)")
    ))?;
    assert_ne!(asked, named, "a type is added where the claim says it");
    Ok(())
}

/// What an equality takes out of a record of a claimed type is of the type
/// the claim gives the member, as the member read in place is: written where
/// its claim holds none of it, the rule is refused, `Error::Mistyped`, naming
/// the variable. Whichever side the pattern is on, whatever `=` ties the
/// record to and however many equalities stand between.
#[dialog_common::test]
fn it_holds_what_an_equality_takes_out_of_a_typed_record_to_its_claim() -> Result<()> {
    let claims = "(concept :ty/t :the demo.ty/t :as {:a text :n (option integer)})
         (concept :c/n :the demo.c/n :as natural) (concept :out/n :the demo.out/n :as {:v natural})
         (concept :out/l :the demo.out/l :as {:n (option integer)}) (concept :out/t :the demo.out/t :as {:v text})
         (concept :do/copy :the demo.do/copy :as {:on entity})";
    let refusal = |rule: &str| -> Result<Option<Error>> {
        let checked = check(&Analyzer::new()?, &format!("{claims} {rule}"));
        Ok(checked.refusals().find_map(|said| said.refusal.clone()))
    };
    let written = |into: &str, body: &str| {
        [
            format!("(deduce {{:when #{{{body}}} :assert #{{(?x {into} {{:v ?a}})}}}})"),
            format!("(induce {{:when #{{{body}}} :assert #{{(?x {into} {{:v ?a}})}}}})"),
            format!(
                "(rule (?x :do/copy! {{:on _}}) @name :demo.do/run {body} \
                 (assert (?x {into} {{:v ?a}})))"
            ),
        ]
    };
    for body in [
        "(?x :ty/t* {:a ?a})",
        "(?x :ty/t* ?w) (?w = {:a ?a})",
        "(?x :ty/t* ?w) ({:a ?a} = ?w)",
        "({:a ?a} = ?w) (?x :ty/t* ?w)",
        "(?x :ty/t* ?u) (?u = ?v) (?v = ?w) (?w = {:a ?a})",
        "(?x :ty/t* ?w) (?w = {:a ?b}) (?a = ?b)",
        "(?x :ty/t* ?w) (?w = {:n (option ?n) :a ?a})",
    ] {
        for rule in written(":out/n*", body) {
            let refused = refusal(&rule)?;
            assert!(
                matches!(
                    &refused,
                    Some(Error::Mistyped(misfit))
                        if misfit.variable == "?a"
                            && misfit.bound == "text"
                            && misfit.declared == "natural"
                ),
                "{rule}: {refused:?}"
            );
        }
        for rule in written(":out/t*", body) {
            assert_eq!(refusal(&rule)?, None, "{rule}");
        }
    }
    // What the pattern leaves is a record of the members it does not name.
    for (into, taken) in [(":out/l*", true), (":out/t*", false)] {
        let rule = format!("(rule (deduce (?x {into} ?r)) (?x :ty/t* ?w) (?w = {{:a _ ... ?r}}))");
        match refusal(&rule)? {
            None => assert!(taken, "{rule}"),
            Some(Error::Mistyped(misfit)) => assert!(!taken && misfit.variable == "?r", "{rule}"),
            Some(other) => panic!("{rule}: {other:?}"),
        }
    }
    // An integer is no natural, and one a natural read gives too is one.
    let number = "(?x :ty/t* ?w) (?w = {:a _ :n (option ?a)})";
    for rule in written(":out/n*", &format!("{number} (integer ?a)")) {
        let refused = refusal(&rule)?;
        assert!(
            matches!(&refused, Some(Error::Mistyped(misfit)) if misfit.bound == "integer"),
            "{rule}: {refused:?}"
        );
    }
    for rule in written(":out/n*", &format!("{number} (?x :c/n* ?a)")) {
        assert_eq!(refusal(&rule)?, None, "{rule}");
    }
    // A value made by a formula that is no text is held to the claim beside
    // the text it is tied to, and one written out is refused in its place.
    let made = "(?x :ty/t* ?w) (?w = {:a ?a}) ({:of 1 :with 2} math-sum ?a)";
    for rule in written(":out/t*", made) {
        let refused = refusal(&rule)?;
        assert!(
            matches!(&refused, Some(Error::Mistyped(misfit)) if misfit.variable == "?a"),
            "{rule}: {refused:?}"
        );
    }
    for rule in written(":out/t*", "(?x :ty/t* ?w) (?w = {:a ?a}) (?a = 3)") {
        let refused = refusal(&rule)?;
        assert!(
            matches!(&refused, Some(Error::Refused(why)) if why.contains("`3` is no text")),
            "{rule}: {refused:?}"
        );
    }
    for rule in written(":out/t*", "(?x :ty/t* ?w) (?w = {:a ?a}) (?a = \"x\")") {
        assert_eq!(refusal(&rule)?, None, "{rule}");
    }
    Ok(())
}

/// A replica that stored a rule before what its pattern takes out of `any`
/// was narrowed holds one that asks no type. The claim of `any` it is written
/// under here gives that body. Written again, the source is a second rule
/// beside the first, and both answer or fire, whether or not the upgrade of
/// rules has run, as nothing says that one is the other. Retracted first, by
/// its name for an effect and by its entity for a deduction, one is left.
#[dialog_common::test]
async fn it_leaves_a_rule_stored_before_beside_the_one_written_again() -> Result<()> {
    let untyped = "(concept :out/t :the demo.out/t :as {:v any})";
    let typed = "(concept :out/t :the demo.out/t :as {:v text})";
    let effect = "(rule (?x :do/copy! {:on _}) @name :demo.do/run (?x :any/odd* {:a ?a}) (assert (?x :out/t* {:v ?a})))";
    let deduce = "(rule (deduce (?x :out/t* {:v ?a})) (?x :any/odd* {:a ?a}))";
    let before =
        "(concept :any/odd :the demo.any/odd :as any) (concept :do/copy :the demo.do/copy :as {:on entity})
         (assert (x:1 :any/odd* {:a 1})) (assert (x:1 :any/odd* {:a \"t\"}))";
    let (one, both) = (
        vec![r#"(x:1 :out/every* {:v "t"})"#],
        vec![r#"(x:1 :out/every* {:v "t"})"#, "(x:1 :out/every* {:v 1})"],
    );
    for rule in [effect, deduce] {
        for (upgrade, retract, expected) in [
            (false, false, &both),
            (true, false, &both),
            (false, true, &one),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(before).await?;
            let stored = format!("{untyped} {rule}");
            notebook.submit(&stored).await?;
            let entity = check(&Analyzer::new()?, &format!("{before} {stored}"))
                .steps()
                .iter()
                .find_map(|step| match step {
                    Step::Deduce(rule) => Some(rule.this().to_string()),
                    Step::Induce(rule) => Some(rule.this().to_string()),
                    _ => None,
                })
                .expect("the form is a rule");
            if upgrade {
                let upgraded = notebook
                    .branch
                    .migrate()
                    .perform(&notebook.operator)
                    .await?
                    .rules;
                assert!(upgraded.reinstalled.is_empty(), "{upgraded:?}");
            }
            if retract {
                notebook.submit(&format!("(uninstall {entity})")).await?;
            }
            notebook.reopen(&[before])?;
            notebook.submit(&format!("{typed} {rule}")).await?;
            notebook
                .submit("(assert (x:1 :do/copy! {:on x:1}))")
                .await?;
            // What both conclude is read through a concept that takes any
            // value: the one written says a text.
            notebook
                .submit("(concept :out/every :the demo.out/t :as any)")
                .await?;
            let (mut rows, _) = notebook.submit("(select (x:1 :out/every* ?v))").await?;
            rows.sort();
            assert_eq!(rows, *expected, "{rule} {upgrade} {retract}");
        }
    }
    Ok(())
}
