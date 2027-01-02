//! A relation claimed `(option text)` is read by `(option ?x)`, which gives
//! a row whether or not there is a value, beside a premise that says which
//! subjects there are.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::{Analyzer, Error, Segment};

#[path = "support/asking.rs"]
mod asking;
use asking::{as_facts, asking};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "\
(concept :app/name :the demo.app/name :as text)
(concept :app/nick :the demo.app/nick :as (option text))
(concept :app/mood :the demo.app/mood :as (option #[:good :bad]))
(concept :app/pal :the demo.app/pal :as (option entity))
(concept :app/title :the demo.app/title :as text)
(concept :app/shown :the demo.app/shown :as text)
(concept :app/seen :the demo.app/seen :as boolean)
(concept :app/person :the demo.app/person :as {:nick (option any)})
(concept :app/go :the demo.app/go :as {:who entity})";

/// Ada has no nick; Bob has one.
const FACTS: &str = r#"
(assert (person:ada :app/name "Ada"))
(assert (person:bob :app/name "Bob" :app/nick "B" :app/mood :good :app/title "Sir"))"#;

async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    Ok(notebook)
}

/// The refusal of `text`.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<Error> {
    let error = notebook
        .submit(text)
        .await
        .err()
        .with_context(|| format!("{text} is accepted"))?;
    error
        .downcast::<Error>()
        .map_err(|error| anyhow::anyhow!("{text}: {error:#}"))
}

/// Every form whose premises are the two given, by its name.
fn forms(premises: &str) -> [(&'static str, String); 4] {
    let nick = match premises.contains("(option ?n)") {
        true => "(option ?n)",
        false => "?n",
    };
    [
        ("select", asking(premises)),
        (
            "deduce",
            format!("(rule (deduce (?p :app/seen true)) {premises})"),
        ),
        (
            "concept",
            format!("(rule (deduce (?p :app/person {{:nick {nick}}})) {premises})"),
        ),
        (
            "effect",
            format!(
                "(rule (_ :app/go! {{:who ?w}}) @name :demo/go {premises} \
                 (assert (?w :app/seen true)))"
            ),
        ),
    ]
}

/// A plain variable is refused in every form, saying what to write, and
/// `(option ?n)` is accepted there.
#[dialog_common::test]
async fn it_refuses_a_plain_variable_in_every_form() -> Result<()> {
    let mut notebook = notebook().await?;
    for (form, text) in forms("(?p :app/name _) (?p :app/nick ?n)") {
        let error = refusal(&mut notebook, &text).await?;
        assert!(matches!(error, Error::ReadUnmarked(_)), "{form}: {error}");
        assert_eq!(
            error.to_string(),
            "(?p :app/nick ?n) reads :app/nick as if it always had a value, and its concept types \
             it `(option text)`: write `(option ?n)`, which gives a row with the value or with \
             none, and add the premise `(text ?n)` to keep only the rows with one",
            "{form}"
        );
    }
    for (_, text) in forms("(?p :app/name _) (?p :app/nick (option ?n))") {
        notebook.submit(&text).await.context(text)?;
    }
    // As one fact of several relations, with a type, and as one of a set
    // of cases.
    for text in [
        "(?p :app/name _ :app/nick ?n)",
        "(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/nick (text ?n)))",
        "(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/mood ?n))",
        "(?p :app/nick ?n)",
    ] {
        let error = refusal(&mut notebook, text).await?;
        assert!(matches!(error, Error::ReadUnmarked(_)), "{text}: {error}");
    }
    Ok(())
}

/// A member of a record that its claim says may be missing is read by the
/// mark too, in a command as well.
#[dialog_common::test]
async fn it_refuses_a_plain_variable_of_an_optional_member() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(concept :app/card :the demo.app/card :as {:name text :nick (option text)})
             (concept :app/ask :the demo.app/ask :as {:who entity :why (option text)})
             (assert (person:ada :app/card {:name "Ada"}))
             (assert (person:bob :app/card {:name "Bob" :nick "B"}))"#,
        )
        .await?;
    for (form, text) in forms("(?p :app/card {:nick ?n})") {
        let error = refusal(&mut notebook, &text).await?;
        assert!(matches!(error, Error::ReadUnmarked(_)), "{form}: {error}");
        assert_eq!(
            error.to_string(),
            "(?p :app/card {:nick ?n}) reads :nick as if it always had a value, and its concept \
             types it `(option text)`: write `(option ?n)`, which gives a row with the value or \
             with none, and add the premise `(text ?n)` to keep only the rows with one",
            "{form}"
        );
    }
    for text in [
        "(?p :app/card {:name _ :nick (text ?n)})",
        "(rule (_ :app/ask! {:who ?p :why ?n}) @name :demo/ask (assert (?p :app/shown ?n)))",
    ] {
        let error = refusal(&mut notebook, text).await?;
        assert!(matches!(error, Error::ReadUnmarked(_)), "{text}: {error}");
    }
    let ada = r#"(person:ada :app/card {:name "Ada"})"#;
    let bob = r#"(person:bob :app/card {:name "Bob" :nick "B"})"#;
    let read = "(?p :app/card {:name ?m :nick (option ?n)})";
    let (rows, _) = notebook.submit(&asking(read)).await?;
    assert_eq!(rows, [ada, bob]);
    let (rows, _) = notebook
        .submit(&asking(&format!("{read} (text ?n)")))
        .await?;
    assert_eq!(as_facts(rows), [bob]);
    // The record says which entity it is of.
    let (rows, _) = notebook
        .submit(
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/card {:nick _}))",
        )
        .await?;
    assert_eq!(rows, [r#"{:p person:bob}"#]);
    Ok(())
}

/// An entity that only optional premises name is refused in every form.
#[dialog_common::test]
async fn it_refuses_an_entity_only_optional_premises_name() -> Result<()> {
    let mut notebook = notebook().await?;
    let alone = [
        "(?p :app/nick (option ?n))",
        "(?p :app/nick (option ?n)) (?p :app/title (option ?t))",
        "(_ :app/nick (option ?n)) (?p :app/name _)",
        // Two that name only each other's subject, and a chain of them.
        "(?p :app/pal (option ?q)) (?q :app/pal (option ?p)) (?n = 1)",
        "(?p :app/pal (option ?q)) (?q :app/nick (option ?n))",
    ];
    for premises in alone {
        for (form, text) in forms(premises) {
            let error = refusal(&mut notebook, &text).await?;
            assert!(
                matches!(error, Error::OnlyOptional(..)),
                "{form} {premises}: {error}"
            );
        }
    }
    let error = refusal(&mut notebook, "(?p :app/nick (option ?n))").await?;
    assert_eq!(
        error.to_string(),
        "(?p :app/nick (option ?n)) holds of every entity there is, with a value or with none, \
         and nothing else says which ?p is: write a variable there and a premise that holds of \
         those meant, as in `(?p :app/name _) (?p :app/nick (option ?nick))`"
    );
    // `unless` says who is not meant, and so not who is.
    let error = refusal(
        &mut notebook,
        r#"(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :app/nick (option ?n)) (unless (?p :app/name "Bob")))"#,
    )
    .await?;
    assert!(matches!(error, Error::OnlyOptional(..)), "{error}");
    // One whose own subject is said says its value, in whatever order.
    for text in [
        "(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/pal (option ?q)) (?q :app/pal (option ?r)))",
        "(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?q :app/pal (option ?r)) (?p :app/pal (option ?q)))",
        "(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/pal (option ?q)) (?q :app/pal (option ?p)))",
    ] {
        notebook.submit(text).await.context(text)?;
    }
    // A command says which entity it is of.
    notebook
        .submit(
            "(rule (_ :app/go! {:who ?p}) @name :demo/who (?p :app/nick (option ?n)) \
             (assert (?p :app/seen true)))",
        )
        .await?;
    Ok(())
}

/// A select reports its first part: where that has no value it reports the
/// subject alone, once something says which subjects there are.
#[dialog_common::test]
async fn it_reports_a_subject_without_the_value_that_may_be_missing() -> Result<()> {
    let mut notebook = notebook().await?;
    for (text, expected) in [
        (
            "(query (deduce (my:row :my/row* {:p ?p :n (option ?n)})) (?p :app/nick (option ?n)) (?p :app/name _))",
            vec!["{:p person:ada}", r#"{:p person:bob :n "B"}"#],
        ),
        ("(person:ada :app/nick (option ?n))", vec!["(person:ada)"]),
    ] {
        let (mut rows, _) = notebook.submit(text).await?;
        rows.sort();
        assert_eq!(rows, expected, "{text}");
    }
    Ok(())
}

/// The premise gives a row either way; `(text ?n)` beside it keeps those
/// that have a value, and lets a head conclude it.
#[dialog_common::test]
async fn it_gives_a_row_with_the_value_or_with_none() -> Result<()> {
    let mut notebook = notebook().await?;
    let ada = r#"(person:ada :app/name "Ada")"#;
    let bob = r#"(person:bob :app/name "Bob" :app/nick "B")"#;
    let read = "(?p :app/name _ :app/nick (option ?n))";
    let (rows, _) = notebook.submit(&asking(read)).await?;
    assert_eq!(rows, [ada, bob]);
    let (rows, _) = notebook
        .submit(&format!(
            "(query (deduce (my:row :my/row* [?p ?name ?n])) (?p :app/name ?name) {read} (text ?n))"
        ))
        .await?;
    assert_eq!(rows, [r#"[person:bob "Bob" "B"]"#]);
    let (rows, _) = notebook
        .submit(&format!(
            "(rule (deduce (?p :app/shown ?n)) {read} (text ?n))\n(?p :app/shown ?n)"
        ))
        .await?;
    assert_eq!(rows, [r#"(person:bob :app/shown "B")"#]);
    let (rows, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/mood (option ?m)) (entity ?m))")
        .await?;
    assert_eq!(rows, [r#"{:p person:bob}"#]);
    Ok(())
}

/// What binds no variable has nothing that may be missing: a constant asks
/// for that value, `_` for any, and `unless` for none.
#[dialog_common::test]
async fn it_reads_a_constant_a_blank_and_an_unless_as_written() -> Result<()> {
    let mut notebook = notebook().await?;
    let ada = "[person:ada]";
    let bob = "[person:bob]";
    for (premise, expected) in [
        (r#"(?p :app/nick "B")"#, bob),
        ("(?p :app/nick _)", bob),
        ("(unless (?p :app/nick _))", ada),
        (r#"(unless (?p :app/nick "B"))"#, ada),
    ] {
        let (rows, _) = notebook
            .submit(&format!(
                "(query (deduce (my:row :my/row* [?p])) (?p :app/name _) {premise})"
            ))
            .await?;
        assert_eq!(rows, [expected], "{premise}");
    }
    // A variable another premise binds is tested under `unless`, not bound:
    // nobody's nick is their name.
    let (rows, _) = notebook
        .submit(
            "(query (deduce (my:row :my/row* [?p])) (?p :app/name ?m) (unless (?p :app/nick ?m)))",
        )
        .await?;
    assert_eq!(rows, [ada, bob]);
    Ok(())
}

/// `(option ?t)` reads a relation claimed without `(option …)` as it did,
/// and a plain `?t` skips who has none.
#[dialog_common::test]
async fn it_reads_a_claim_that_is_not_optional_either_way() -> Result<()> {
    let mut notebook = notebook().await?;
    let ada = r#"{:p person:ada}"#;
    let bob = r#"{:p person:bob}"#;
    let (rows, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/title (option ?t)))")
        .await?;
    assert_eq!(rows, [ada, bob]);
    let (rows, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/title ?t))")
        .await?;
    assert_eq!(rows, [bob]);
    Ok(())
}

/// A rule stored while the claim was not optional reads as it did once the
/// claim is, by its author and by whoever pulls it: it is stored by the
/// attribute, which a claim's `(option …)` does not change. Only writing it
/// again is refused.
#[dialog_common::test]
async fn a_stored_rule_that_reads_plainly_still_answers() -> Result<()> {
    let (mut main, mut other) = Notebook::open_two().await?;
    let claims = CLAIMS.replace("(option text)", "text");
    let rule = "(rule (deduce (?p :app/shown ?n)) (?p :app/nick ?n))";
    let shown = "(?p :app/shown ?n)";
    let bob = [r#"(person:bob :app/shown "B")"#];
    other.submit(&claims).await?;
    other.submit(FACTS).await?;
    other.submit(rule).await?;
    assert_eq!(other.submit(shown).await?.0, bob);

    main.submit(CLAIMS).await?;
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&main.operator)
        .await?;
    main.branch.refresh(&main.operator).await?;
    assert_eq!(main.submit(shown).await?.0, bob);
    let (rows, _) = main
        .submit("(query (deduce (my:row :my/row* {:p ?p})) (?p :app/name _) (?p :app/nick (option ?n)))")
        .await?;
    assert_eq!(rows.len(), 2, "{rows:?}");

    other
        .submit("(concept :app/nick :the demo.app/nick :as (option text))")
        .await?;
    assert_eq!(other.submit(shown).await?.0, bob);
    let error = refusal(&mut other, rule).await?;
    assert!(matches!(error, Error::ReadUnmarked(_)), "{error}");
    Ok(())
}

/// So does one that reads a member of a record plainly.
#[dialog_common::test]
async fn a_stored_rule_that_reads_a_member_plainly_still_answers() -> Result<()> {
    let (mut main, mut other) = Notebook::open_two().await?;
    let claim = |kind: &str| {
        format!(
            "(concept :app/card :the demo.app/card :as {{:name text :nick {kind}}}) (concept :app/shown :the demo.app/shown :as text)"
        )
    };
    let rule = "(rule (deduce (?p :app/shown ?n)) (?p :app/card {:nick ?n}))";
    let shown = "(?p :app/shown ?n)";
    let bob = [r#"(person:bob :app/shown "B")"#];
    other.submit(&claim("text")).await?;
    other
        .submit(r#"(assert (person:bob :app/card {:name "Bob" :nick "B"}))"#)
        .await?;
    other.submit(rule).await?;
    assert_eq!(other.submit(shown).await?.0, bob);

    main.submit(&claim("(option text)")).await?;
    main.submit(r#"(assert (person:ada :app/card {:name "Ada"}))"#)
        .await?;
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&main.operator)
        .await?;
    main.branch.refresh(&main.operator).await?;
    assert_eq!(main.submit(shown).await?.0, bob);

    // The session that made the first claim takes it back to make the member
    // optional, by the line it is told.
    let anew = claim("(option text)");
    let error = refusal(&mut other, &anew).await?;
    let Error::Overlapping(_, _, taking_back) = &error else {
        anyhow::bail!("{error}");
    };
    other
        .submit(&format!("{} {anew}", taking_back.before.join(" ")))
        .await?;
    assert_eq!(other.submit(shown).await?.0, bob);
    Ok(())
}

/// A record or a collection is not typed `(option …)` whole: a member of
/// the one is, and the other may have no entries.
#[dialog_common::test]
async fn it_refuses_an_optional_record_and_collection() -> Result<()> {
    let mut notebook = notebook().await?;
    for kind in ["{:t text}", "{text text}"] {
        let text = format!("(concept :app/card :the demo.app/card :as (option {kind}))");
        let error = refusal(&mut notebook, &text).await?;
        assert!(
            matches!(&error, Error::Refused(said) if said.contains("say it of the members")),
            "{kind}: {error}"
        );
    }
    notebook
        .submit("(concept :app/card :the demo.app/card :as {:t (option text)})")
        .await?;
    Ok(())
}

/// What may be missing is written only where the claim says that it may
/// be: under a relation and under a member of a record, by an effect and by
/// an assertion.
#[dialog_common::test]
async fn it_refuses_an_optional_value_a_claim_says_is_always_there() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            "(concept :app/card :the demo.app/card :as {:name text :nick (option text)})
             (concept :app/tag :the demo.app/tag :as text)",
        )
        .await?;
    let effect = |name: &str, fact: &str| {
        format!(
            "(rule (_ :app/go! {{:who ?p}}) @name :demo/{name} \
             (?p :app/nick (option ?n)) (assert (?p :app/seen true)) (assert {fact}))"
        )
    };
    for (key, fact) in [
        ("title", "(?p :app/title (option ?n))"),
        ("name", "(?p :app/card {:name (option ?n)})"),
    ] {
        let error = refusal(&mut notebook, &effect("refused", fact)).await?;
        assert!(
            matches!(error, Error::WritesOptional(..)),
            "{fact}: {error}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "`:{} (option ?n)` writes what may be missing where the concept, `text`, says that \
                 there is always a value: declare it `(option text)`, or write `?n` where it is \
                 known to have one",
                match key {
                    "title" => "app/title",
                    other => other,
                }
            )
        );
    }
    notebook
        .submit(
            "(rule (_ :app/go! {:who ?p}) @name :demo/kept \
             (?p :app/nick (option ?n)) (text ?n) (assert (?p :app/shown ?n)))",
        )
        .await?;
    let error = refusal(
        &mut notebook,
        r#"(assert (person:ada :app/title (option "Dr")))"#,
    )
    .await?;
    // A constant is never missing, whatever the claim says.
    assert!(matches!(error, Error::MarksConstant(..)), "{error}");
    // Where it may be missing it is written, and left out where it is: of
    // many values, a subject may have none.
    for (name, fact) in [
        ("nick", "(?p :app/nick (option ?n))"),
        ("card", r#"(?p :app/card {:name "x" :nick (option ?n)})"#),
        ("tag", "(?p :app/tag* (option ?n))"),
    ] {
        notebook.submit(&effect(name, fact)).await.context(fact)?;
    }
    notebook
        .submit("(:app/go! {:who person:ada}) (:app/go! {:who person:bob})")
        .await?;
    let (rows, _) = notebook.submit("(?p :app/tag* ?t)").await?;
    assert_eq!(rows, [r#"(person:bob :app/tag* "B")"#]);
    let (rows, _) = notebook.submit("(?p :app/card ?c)").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    let (rows, _) = notebook.submit("(?p :app/shown ?n)").await?;
    assert_eq!(rows, [r#"(person:bob :app/shown "B")"#]);
    Ok(())
}

/// Relations with a list and a record, and rules about syntax that give
/// `(option ?v)` in each place a fact is written or read, one through another.
const MARKING: &str = "\
(concept :app/any :the demo.app/any :as any)
(concept :app/found :the demo.app/found :as boolean)
(concept :app/age :the demo.app/age :as (option integer))
(rule (deduce (?f :syntax-expansion* `(assert (?p :app/nick (option ?v)))))
  (?f :syntax-form `(app/call ?p ?v)))
(rule (deduce (?f :syntax-expansion* `(app/call ?p ?v)))
  (?f :syntax-form `(app/name-it ?p ?v)))
(rule (deduce (?f :syntax-expansion* `(assert (?p :app/any {:a 1 :b (option ?v)}))))
  (?f :syntax-form `(app/record ?p ?v)))
(rule (deduce (?f :syntax-expansion* `(assert (?p :app/any [1 (option ?v)]))))
  (?f :syntax-form `(app/list ?p ?v)))
(rule (deduce (?f :syntax-expansion* `(app/list ?p ?v)))
  (?f :syntax-form `(app/listed ?p ?v)))
(rule (deduce (?f :syntax-expansion*
    `(rule (deduce (?p :app/found true)) (?p :app/any [1 (option ?v)]))))
  (?f :syntax-form `(app/find ?v)))
(rule (deduce (?f :syntax-expansion*
    `(rule (deduce (?p :app/seen true)) (?p :app/name _) (?p :app/nick (option ?v)))))
  (?f :syntax-form `(app/nicked ?v)))";

/// `option` marks a variable that may be missing. An author who marks a
/// constant is told so wherever a fact is read or written, and nothing of the
/// text is applied.
#[dialog_common::test]
async fn it_refuses_a_constant_marked_as_one_that_may_be_missing() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook.submit(MARKING).await?;
    let name = "(?p :app/name _)";
    for (text, constant) in [
        (
            format!(r#"(query (deduce (my:row :my/row* {name})) (?p :app/nick (option "B")))"#),
            r#""B""#,
        ),
        (
            format!("(query (deduce (my:row :my/row* {name})) (?p :app/age (option 4)))"),
            "4",
        ),
        (
            format!("(query (deduce (my:row :my/row* {name})) (?p :app/age (option (integer 4))))"),
            "(integer 4)",
        ),
        (
            format!("(query (deduce (my:row :my/row* {name})) (?p :app/mood (option :good)))"),
            ":good",
        ),
        (
            format!("(query (deduce (my:row :my/row* {name})) (?p :app/any (option [1 2])))"),
            "[1 2]",
        ),
        (
            format!("(query (deduce (my:row :my/row* {name})) (?p :app/any [_ (option 2)]))"),
            "2",
        ),
        (
            format!("(query (deduce (my:row :my/row* {name})) (?p :app/any {{:a (option 2)}}))"),
            "2",
        ),
        (
            format!(
                r#"(query (deduce (my:row :my/row* {name})) (unless (?p :app/nick (option "B"))))"#
            ),
            r#""B""#,
        ),
        (
            format!(r#"(rule (deduce (?p :app/nick (option "B"))) {name})"#),
            r#""B""#,
        ),
        (
            format!(
                r#"(rule (deduce (?p :app/seen true)) (deduce (?p :app/nick (option "B"))) {name})"#
            ),
            r#""B""#,
        ),
        (
            format!("(rule (deduce (?p :app/any [1 (option 2)])) {name})"),
            "2",
        ),
        (
            format!("(rule (deduce (?p :app/any {{:a (option 2)}})) {name})"),
            "2",
        ),
        (
            r#"(rule (_ :app/go! {:who ?p}) (assert (?p :app/nick (option "B"))))"#.into(),
            r#""B""#,
        ),
        (
            r#"(rule (_ :app/go! {:who ?p}) (retract (?p :app/nick (option "B"))))"#.into(),
            r#""B""#,
        ),
        ("(:app/go! {:who (option person:ada)})".into(), "person:ada"),
        (
            r#"(assert (person:ada :app/nick (option "B")))"#.into(),
            r#""B""#,
        ),
        ("(assert (person:ada :app/any [1 (option 2)]))".into(), "2"),
        ("(assert (person:ada :app/any {:a (option 2)}))".into(), "2"),
        // What a rule about syntax gives is written by its author too.
        (
            r#"(rule (deduce (?f :syntax-expansion* `(assert (?p :app/nick (option "B")))))
                 (?f :syntax-form `(app/b ?p)))"#
                .into(),
            r#""B""#,
        ),
    ] {
        let whole = format!("(assert (person:cy :app/name \"Cy\")) {text}");
        let error = refusal(&mut notebook, &whole).await?;
        assert!(
            matches!(&error, Error::MarksConstant(_, held) if held == constant),
            "{text}: {error}"
        );
    }
    let error = refusal(
        &mut notebook,
        r#"(assert (person:ada :app/nick (option "B")))"#,
    )
    .await?;
    assert_eq!(
        error.to_string(),
        "`(option \"B\")`: `option` marks a variable that may be missing, and a constant can't \
         be: write `\"B\"`"
    );
    let (rows, _) = notebook.submit("(?p :app/name ?n)").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    Ok(())
}

/// Read form by form, a form that marks a constant is refused alone, a rule of
/// several conclusions whole, and the forms around it stand at their places.
#[dialog_common::test]
async fn it_refuses_only_the_form_that_marks_a_constant() -> Result<()> {
    let notebook = notebook().await?;
    let document = format!(
        "{CLAIMS}
         (rule (deduce (?p :app/title ?n)) (deduce (?p :app/shown ?n)) (?p :app/name ?n))
         (rule (deduce (?p :app/seen true)) (deduce (?p :app/nick (option \"B\")))
           (?p :app/name _))
         (assert (person:cy :app/name \"Cy\"))"
    );
    let forms = dialog_notation::parse(&document)?.len();
    let analyzer = Analyzer::new()?;
    let (branch, env) = (&notebook.branch, &notebook.operator);
    for checked in [
        dialog_notation::compiler::check_forms(&analyzer, &document),
        dialog_notation::check_forms(&analyzer, branch, &document, env).await?,
    ] {
        let refused: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(
                refused.as_slice(),
                [said] if matches!(&said.refusal, Some(Error::MarksConstant(..)))
                    && said.path.first() == Some(&Segment::Item(forms - 2))
            ),
            "{refused:?}"
        );
        let without = document.replace(
            "(rule (deduce (?p :app/seen true)) (deduce (?p :app/nick (option \"B\")))
           (?p :app/name _))",
            "",
        );
        assert_ne!(without, document);
        let without = dialog_notation::check(&analyzer, branch, &without, env).await?;
        assert_eq!(without.refusals().count(), 0);
        assert_eq!(checked.steps().len(), without.steps().len());
    }
    Ok(())
}

/// `(option _)` asks for no value, and a list `(option 1)` that is data, or in
/// the pattern of a rule about syntax, marks nothing an author reads or writes.
#[dialog_common::test]
async fn it_takes_a_mark_that_is_no_constants() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook.submit(MARKING).await?;
    let (rows, _) = notebook
        .submit("(query (deduce (my:row :my/row* {:p ?p :n ?n})) (?p :app/name ?n) (?p :app/nick (option _)))")
        .await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    // A type says of a member that it may be missing, by a type.
    for kind in ["{:a (option natural)}", "{:a (option #[:x :y])}"] {
        let text = format!(
            "(query (deduce (my:row :my/row* [?p])) (?p :app/name _) (?p :app/any ({kind} ?r)))"
        );
        let (rows, _) = notebook.submit(&text).await.context(text)?;
        assert!(rows.is_empty(), "{rows:?}");
    }
    for text in [
        "(assert (person:ada :app/any '(f (option 1))))",
        "(assert (person:ada :app/any `(f (option 1))))",
        "(rule (deduce (?f :syntax-expansion* `(assert (?p :app/seen true))))
           (?f :syntax-form `(app/see ?p (option 1))))",
    ] {
        notebook.submit(text).await.context(text)?;
    }
    Ok(())
}

/// A rule about syntax marks its own variable, and a use that gives a constant
/// for it says that value, through as many rules as it goes, also in a list and
/// in a record.
#[dialog_common::test]
async fn it_takes_a_constant_given_for_a_marked_variable() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook.submit(MARKING).await?;
    notebook
        .submit(
            r#"(app/name-it person:ada "A")
               (app/record person:ada 2) (app/listed person:bob 2)"#,
        )
        .await?;
    let (rows, _) = notebook.submit(r#"(?p :app/nick "A")"#).await?;
    assert_eq!(rows, [r#"(person:ada :app/nick "A")"#]);
    let (mut rows, _) = notebook.submit("(?p :app/any ?v)").await?;
    rows.sort();
    assert_eq!(
        rows,
        [
            "(person:ada :app/any {:a 1 :b 2})",
            "(person:bob :app/any [1 2])"
        ]
    );
    notebook.submit("(app/find 2)").await?;
    let (rows, _) = notebook.submit("(?p :app/found true)").await?;
    assert_eq!(rows, ["(person:bob :app/found true)"]);
    notebook.submit(r#"(app/nicked "B")"#).await?;
    let (rows, _) = notebook.submit("(?p :app/seen true)").await?;
    assert_eq!(rows, ["(person:bob :app/seen true)"]);
    Ok(())
}
