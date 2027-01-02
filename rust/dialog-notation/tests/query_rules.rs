//! A question is a bare relation, `(?t :team/name ?n)`, or a rule tried once,
//! `(query (deduce FACT) premise…)`: it answers the facts that the rule
//! concludes, as the saved rule would, and keeps nothing.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::live::Live;
use dialog_notation::{Error, Severity};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = "
    (concept :person/team :the app.person/team :as entity)
    (concept :person/age :the app.person/age :as natural)
    (concept :person/name :the app.person/name :as text)
    (concept :team/name :the app.team/name :as text)
    (concept :team/tag :the app.team/tag :as text)
    (concept :team/size :the app.team/size :as natural)
    (concept :list/item :the app.list.item :as {keyword entity})
    (concept :a/edge :the app.a/edge :as entity)
    (concept :a/reach :the app.a/reach :as entity)";

const HELD: &str = r#"
    (assert (team:red :team/name "Red" :team/tag* "x"))
    (assert (team:red :team/tag* "y"))
    (assert (team:blue :team/name "Blue"))
    (assert (p:1 :person/team team:red :person/age 30 :person/name "Ada"))
    (assert (p:2 :person/team team:red :person/age 40 :person/name "Bob"))
    (assert (list:a :list/item* {:a p:1}))
    (assert (list:a :list/item* {:b p:2}))
    (assert (n:1 :a/edge* n:2))
    (assert (n:2 :a/edge* n:3))
    (assert (n:3 :a/edge* n:4))"#;

async fn opened() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for forms in [CLAIMED, HELD] {
        notebook.submit(forms).await.context(forms)?;
    }
    Ok(notebook)
}

/// What `form` answers, in an order of its own.
async fn answers(notebook: &mut Notebook, form: &str) -> Result<Vec<String>> {
    let mut found = notebook
        .submit(form)
        .await
        .with_context(|| form.to_string())?
        .0;
    found.sort();
    Ok(found)
}

/// A fact with no variable that holds nowhere may be one that was to be stored:
/// the answer is empty, and a warning says so and shows the `assert`. Nothing
/// is said of one that holds, or of a question that says a variable or `_`.
#[dialog_common::test]
async fn a_fact_that_does_not_hold_is_said_not_to_be_stored() -> Result<()> {
    let mut notebook = opened().await?;
    let fact = r#"(team:red :team/name "Rot")"#;
    let (rows, said) = notebook.submit(fact).await?;
    assert!(rows.is_empty(), "{rows:?}");
    let [said] = said.as_slice() else {
        panic!("{said:?}");
    };
    assert_eq!(said.severity(), Severity::Warning);
    assert!(
        said.message.contains(&format!("`(assert {fact})`")),
        "{said:?}"
    );
    for quiet in [
        r#"(team:red :team/name "Red")"#,
        r#"(?t :team/name "Rot")"#,
        "(team:green :team/name _)",
        r#"(query (deduce (team:red :my/old "Rot")) (team:red :team/name "Rot"))"#,
    ] {
        let (_, said) = notebook.submit(quiet).await?;
        assert!(said.is_empty(), "{quiet}: {said:?}");
    }
    Ok(())
}

async fn refused(notebook: &mut Notebook, form: &str) -> Error {
    match notebook.submit(form).await {
        Ok(found) => panic!("{form} answers {found:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(error) => panic!("{form}: {error:?}"),
        },
    }
}

/// Each question and what it answers.
const ANSWERED: &[(&str, &[&str])] = &[
    (
        "(?t :team/name ?n)",
        &[
            r#"(team:blue :team/name "Blue")"#,
            r#"(team:red :team/name "Red")"#,
        ],
    ),
    // A fact with no variable is given back where it holds.
    (
        r#"(team:red :team/name "Red")"#,
        &[r#"(team:red :team/name "Red")"#],
    ),
    (r#"(team:red :team/name "Rot")"#, &[]),
    (
        "(team:red :team/tag* ?tag)",
        &[
            r#"(team:red :team/tag* "x")"#,
            r#"(team:red :team/tag* "y")"#,
        ],
    ),
    // No concept declares `:my/size`.
    (
        "(query (deduce (?t :my/size (count ?p))) (?t :team/name _) (?p :person/team ?t))",
        &["(team:blue :my/size 0)", "(team:red :my/size 2)"],
    ),
    (
        "(query (deduce (?t :my/card {:name ?n :size (count ?p)}))
            (?t :team/name ?n) (?p :person/team ?t))",
        &[
            r#"(team:blue :my/card {:name "Blue" :size 0})"#,
            r#"(team:red :my/card {:name "Red" :size 2})"#,
        ],
    ),
    (
        r#"(query (deduce (team:red :my/has {:query :tags :tag ?tag})) (team:red :team/tag ?tag))"#,
        &[r#"(team:red :my/has {:query :tags :tag "x"})"#],
    ),
    (
        "(query (deduce (?t :my/pair* [?n ?tag])) (?t :team/name ?n) (?t :team/tag* ?tag))",
        &[
            r#"(team:red :my/pair* ["Red" "x"])"#,
            r#"(team:red :my/pair* ["Red" "y"])"#,
        ],
    ),
    (
        "(query (deduce (?t :my/size ?c)) (?t :team/name _) (?p :person/team ?t)
            (?c = (count ?p)) (?c > 1))",
        &["(team:red :my/size 2)"],
    ),
    (
        "(query (deduce (?l :list/item* {?at ?p})) (?l :list/item* {?at ?p}) (?p :person/age 30))",
        &[r#"(list:a :list/item* {"a" p:1})"#],
    ),
    (
        "(query (deduce (?l :my/people (list ?p :by ?at)))
            (?l :list/item* {_ _}) (?l :list/item* {?at ?p}))",
        &["(list:a :my/people [p:1 p:2])"],
    ),
    // Several facts, each as it is.
    (
        "(query (deduce (?t :my/n ?n)) (deduce (?t :my/size* ?age))
            (?t :team/name ?n) (?p :person/team ?t) (?p :person/age ?age))",
        &[
            "(team:red :my/size* 30)",
            "(team:red :my/size* 40)",
            r#"(team:red :my/n "Red")"#,
        ],
    ),
    // Its own facts of a declared name, and not those that are stored.
    (
        r#"(query (deduce (?t :team/name "No")) (?t :team/tag* "x"))"#,
        &[r#"(team:red :team/name "No")"#],
    ),
    // A relation that it reads and concludes: what is stored, and what it
    // concludes from there on.
    (
        "(query (deduce (?a :a/edge* ?c)) (?a :a/edge* ?b) (?b :a/edge* ?c))",
        &[
            "(n:1 :a/edge* n:3)",
            "(n:1 :a/edge* n:4)",
            "(n:2 :a/edge* n:4)",
        ],
    ),
];

#[dialog_common::test]
async fn a_question_answers_the_facts_it_concludes() -> Result<()> {
    let mut notebook = opened().await?;
    for (form, expected) in ANSWERED {
        let mut expected: Vec<String> = expected.iter().map(ToString::to_string).collect();
        expected.sort();
        assert_eq!(answers(&mut notebook, form).await?, expected, "{form}");
    }
    Ok(())
}

/// A query is the rule that it becomes with one word changed: saved, the rule
/// concludes the same facts.
#[dialog_common::test]
async fn a_query_answers_what_its_rule_concludes_once_saved() -> Result<()> {
    for (fact, premises) in [
        (
            "(?t :team/size (count ?p))",
            "(?t :team/name _) (?p :person/team ?t)",
        ),
        ("(?a :a/reach* ?c)", "(?a :a/edge* ?b) (?b :a/edge* ?c)"),
        (
            "(?t :team/size ?c)",
            "(?t :team/name _) (?p :person/team ?t) (?c = (count ?p))",
        ),
    ] {
        let mut notebook = opened().await?;
        let query = format!("(query (deduce {fact}) {premises})");
        let tried = answers(&mut notebook, &query).await?;
        assert!(!tried.is_empty(), "{query}");
        let name = fact.split_whitespace().nth(1).context("a name")?;
        let read = format!("(?s {name} ?v)");
        assert_eq!(
            answers(&mut notebook, &read).await?,
            Vec::<String>::new(),
            "{query} keeps nothing"
        );
        notebook
            .submit(&format!("(rule (deduce {fact}) {premises})"))
            .await?;
        assert_eq!(answers(&mut notebook, &read).await?, tried, "{query}");
    }
    Ok(())
}

/// Nothing is staged for a query, and the name it gives is no more known
/// after it than before.
#[dialog_common::test]
async fn a_query_keeps_nothing() -> Result<()> {
    let mut notebook = opened().await?;
    let before = notebook.branch.revision();
    let query =
        "(query (deduce (?t :my/size (count ?p))) (_ :person/team ?t) (?p :person/team ?t))";
    assert_eq!(
        answers(&mut notebook, query).await?,
        ["(team:red :my/size 2)"]
    );
    assert_eq!(notebook.branch.revision(), before);
    let error = refused(&mut notebook, "(?t :my/size ?n)").await;
    assert!(matches!(&error, Error::Undeclared(_)), "{error:?}");
    Ok(())
}

#[dialog_common::test]
async fn a_query_that_cannot_answer_is_refused() -> Result<()> {
    type Says = fn(&Error) -> bool;
    let cases: &[(&str, Says)] = &[
        // It would take away what it gives.
        (
            r#"(query (deduce (?t :team/name "None")) (?p :person/team ?t) (unless (?t :team/name _)))"#,
            |error| matches!(error, Error::TestsItself(_)),
        ),
        (
            r#"(query (deduce (?t :my/x "None")) (?p :person/team ?t) (unless (?t :my/x _)))"#,
            |error| matches!(error, Error::TestsItself(_)),
        ),
        // A query is asked, and writes nothing.
        (
            r#"(query (assert (?t :team/name "No")) (?t :team/tag* _))"#,
            |error| matches!(error, Error::Refused(said) if said.contains("assert")),
        ),
        (
            r#"(query (?t :team/tag* _) (retract (?t :team/name _)))"#,
            |error| matches!(error, Error::Refused(said) if said.contains("retract")),
        ),
        ("(query (deduce (?t :team/name ?n)))", |error| {
            matches!(error, Error::Refused(_))
        }),
        ("(query (?t :team/name ?n))", |error| {
            matches!(error, Error::Refused(_))
        }),
        // Nothing is kept under an attribute.
        (
            "(query (deduce (?t :app.my/n ?n)) (?t :team/name ?n))",
            |error| matches!(error, Error::Refused(said) if said.contains("`:my/n`")),
        ),
        // The type of a name that is declared holds.
        (
            "(query (deduce (?t :team/size ?n)) (?t :team/name ?n))",
            |_| true,
        ),
        // A misspelt relation is no empty answer.
        (
            "(query (deduce (?t :my/n ?n)) (?t :team/nam ?n))",
            |error| matches!(error, Error::Undeclared(_)),
        ),
        // Several values, and no star.
        (
            "(query (deduce (?t :my/tag ?n)) (?t :team/tag* ?n))",
            |_| true,
        ),
    ];
    let mut notebook = opened().await?;
    for (form, says) in cases {
        let error = refused(&mut notebook, form).await;
        assert!(says(&error), "{form}: {error:?}");
    }
    Ok(())
}

/// Two queries of one name that answer differently, followed at once, and a
/// relation that one of them concludes.
#[dialog_common::test]
async fn queries_followed_at_once_keep_apart() -> Result<()> {
    let mut notebook = opened().await?;
    let asked = [
        "(query (deduce (?t :my/size (count ?p))) (_ :person/team ?t) (?p :person/team ?t))",
        "(query (deduce (?t :my/size (count ?tag))) (?t :team/tag* ?tag) (?t :team/name _))",
        r#"(query (deduce (?t :team/name "No")) (?t :team/tag* "x"))"#,
        "(query (deduce (?a :a/edge* ?c)) (?a :a/edge* ?b) (?b :a/edge* ?c))",
        "(query (deduce (?t :my/n ?n)) (deduce (?t :my/m ?n)) (?t :team/name ?n))",
        "(?t :team/name ?n)",
    ];
    let live = Live::new(notebook.branch.clone());
    let mut followed = Vec::new();
    for form in asked {
        followed.push((form, live.standing(notebook.select(form)?)?));
    }
    for step in [
        "",
        r#"(assert (p:4 :person/team team:red :person/name "Dot"))"#,
        r#"(assert (team:blue :team/tag* "x"))"#,
        "(assert (n:4 :a/edge* n:5))",
        "(retract (n:1 :a/edge* n:2))",
    ] {
        if !step.is_empty() {
            notebook.submit(step).await.context(step)?;
        }
        for (form, standing) in &mut followed {
            let asked = answers(&mut notebook, form).await?;
            if let Some(rows) = standing.poll(&notebook.operator).await? {
                let mut rows: Vec<String> = rows.into_iter().map(|row| row.to_string()).collect();
                rows.sort();
                assert_eq!(rows, asked, "{form} after {step}");
            } else {
                // Nothing of it changed, which the next step that changes it
                // says.
                assert!(!step.is_empty(), "{form} says its first rows");
            }
        }
    }
    Ok(())
}

/// What a syntax rule writes may ask either way, and a use of one stands
/// among the premises of a query.
#[dialog_common::test]
async fn syntax_rules_write_queries_and_stand_in_them() -> Result<()> {
    let mut notebook = opened().await?;
    for forms in [
        "(rule (deduce (?f :syntax-expansion* `(?p :person/team ?t)))
            (?f :syntax-form `(my/team-of ?p ?t)))",
        "(rule (deduce (?f :syntax-expansion*
            `(query (deduce (?t ?name (count ?p))) (_ :person/team ?t) (?p :person/team ?t))))
            (?f :syntax-form `(my/sizes ?name)))",
        "(rule (deduce (?f :syntax-expansion* `(?t ?rel ?n))) (?f :syntax-form `(my/names ?t ?rel ?n)))",
    ] {
        notebook.submit(forms).await.context(forms)?;
    }
    for (form, expected) in [
        (
            "(query (deduce (?t :my/size (count ?p))) (my/team-of _ ?t) (my/team-of ?p ?t))",
            "(team:red :my/size 2)",
        ),
        ("(my/sizes :my/size)", "(team:red :my/size 2)"),
        ("(my/team-of p:1 ?t)", "(p:1 :person/team team:red)"),
    ] {
        assert_eq!(answers(&mut notebook, form).await?, [expected], "{form}");
    }
    // One that means either of two forms, each of a rule of its own.
    for forms in [
        "(rule (deduce (?f :syntax-expansion* `(?t :team/name ?n))) (?f :syntax-form `(my/said ?t ?n)))",
        "(rule (deduce (?f :syntax-expansion* `(?t :team/tag* ?n))) (?f :syntax-form `(my/said ?t ?n)))",
    ] {
        notebook.submit(forms).await.context(forms)?;
    }
    let said = [
        r#"(team:blue :my/says* "Blue")"#,
        r#"(team:red :my/says* "Red")"#,
        r#"(team:red :my/says* "x")"#,
        r#"(team:red :my/says* "y")"#,
    ];
    let query = "(query (deduce (?t :my/says* ?n)) (my/said ?t ?n))";
    assert_eq!(answers(&mut notebook, query).await?, said);
    let query = "(query (deduce (?t :my/says ?n)) (my/said ?t ?n))";
    let error = refused(&mut notebook, query).await;
    assert!(matches!(&error, Error::Shape(_)), "{error:?}");
    let query =
        r#"(query (deduce (?t :my/quiet true)) (?t :team/name _) (unless (my/said ?t "x")))"#;
    assert_eq!(
        answers(&mut notebook, query).await?,
        ["(team:blue :my/quiet true)"]
    );
    assert_eq!(
        answers(&mut notebook, "(my/names ?t :team/name ?n)")
            .await?
            .len(),
        2
    );
    Ok(())
}
