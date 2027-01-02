//! `:in _` reads in any layer: it is `:in ?layer` where nothing else names
//! `?layer`, in every form that takes one. What is accepted of the one is of
//! the other, and answers the same; what is refused, for the same.
//!
//! A rule stored with a blank in the place of its layer, by 0.5 or by a build
//! in which `:in _` elected one value across every layer, goes on electing. It
//! is shown in its primitive form, which alone says so.

use std::mem::discriminant;

use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_notation::{Error, Step, parse};
use dialog_query::definition::NamedDefinition;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// `t:1` has a title in each of two layers, `t:2` in the session alone, and
/// `t:3` none. `t:1` has one tag twice, in two layers.
const HELD: &str = r#"(concept :todo/title :the app.todo/title :as text)
(concept :todo/tag :the app.todo/tag :as text)
(concept :todo/note :the app.todo.note :as {text text})
(concept :todo/card :the app.todo/card :as {:a text :b text})
(concept :todo/there :the app.todo/there :as boolean)
(concept :todo/seen :the app.todo/seen :as text)
(concept :todo/size :the app.todo/size :as natural)
(concept :todo/got :the app.todo/got :as {:title (option text)})
(concept :todo/view :the app.todo/view :as {:html any})
(concept :todo/poke :the app.todo/poke :as {:item entity})
(view/html (?t :todo/view [:p ?x]) (?t :todo/title ?x))
(assert (t:1 :todo/there true)) (assert (t:2 :todo/there true)) (assert (t:3 :todo/there true))
(assert (t:1 :todo/title "stored"))
(assert (t:1 :todo/title "here" :in :session))
(assert (t:2 :todo/title "alone" :in :session))
(assert (t:1 :todo/tag* "a")) (assert (t:1 :todo/tag* "b"))
(assert (t:1 :todo/tag* "a" :in :session)) (assert (t:1 :todo/tag* "c" :in :session))
(assert (t:1 :todo/note* {"k" "stored"}))
(assert (t:1 :todo/note* {"k" "here"} :in :session))
(assert (t:1 :todo/card {:a "stored" :b "b"}))
(assert (t:1 :todo/card {:a "here" :b "b"} :in :session))"#;

/// What `text` answers beside [`HELD`], sorted, or what it is refused for.
async fn answered(text: &str) -> Result<Result<Vec<String>, Error>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(HELD).await?;
    Ok(match notebook.submit(text).await {
        Ok((mut rows, _)) => {
            rows.sort();
            Ok(rows)
        }
        Err(error) => Err(error.downcast::<Error>()?),
    })
}

/// Each `%` of a text is the layer. What it answers is given.
const ACCEPTED: &[(&str, &[&str])] = &[
    (
        "(?t :todo/title ?x :in %)",
        &[
            r#"(t:1 :todo/title "here")"#,
            r#"(t:1 :todo/title "stored")"#,
            r#"(t:2 :todo/title "alone")"#,
        ],
    ),
    (
        "(t:1 :todo/title ?x :in %)",
        &[
            r#"(t:1 :todo/title "here")"#,
            r#"(t:1 :todo/title "stored")"#,
        ],
    ),
    // The value is looked for in each layer.
    (
        r#"(?t :todo/title "stored" :in %)"#,
        &[r#"(t:1 :todo/title "stored")"#],
    ),
    (
        "(?t :todo/tag* ?x :in %)",
        &[
            r#"(t:1 :todo/tag* "a")"#,
            r#"(t:1 :todo/tag* "b")"#,
            r#"(t:1 :todo/tag* "c")"#,
        ],
    ),
    (
        "(?t :todo/note* {?k ?x} :in %)",
        &[
            r#"(t:1 :todo/note* {"k" "here"})"#,
            r#"(t:1 :todo/note* {"k" "stored"})"#,
        ],
    ),
    (
        "(?t :todo/card {:a ?a} :in %)",
        &[
            r#"(t:1 :todo/card {:a "here" :b "b"})"#,
            r#"(t:1 :todo/card {:a "stored" :b "b"})"#,
        ],
    ),
    (
        "(query (deduce (my:row :my/row* {:x ?x})) (?t :todo/there true) (?t :todo/title ?x :in %))",
        &[r#"{:x "alone"}"#, r#"{:x "here"}"#, r#"{:x "stored"}"#],
    ),
    // What may be missing is where no layer has it, and only there.
    (
        "(query (deduce (my:row :my/row* {:t ?t :x (option ?x)})) (?t :todo/there true) (?t :todo/title (option ?x) :in %))",
        &[
            r#"{:t t:1 :x "here"}"#,
            r#"{:t t:1 :x "stored"}"#,
            r#"{:t t:2 :x "alone"}"#,
            r#"{:t t:3}"#,
        ],
    ),
    (
        "(rule (deduce (?t :todo/got* {:title (option ?x)})) (?t :todo/there true)
           (?t :todo/title (option ?x) :in %))
         (?t :todo/got* {:title (option ?x)})",
        &[
            r#"(t:1 :todo/got* {:title "here"})"#,
            r#"(t:1 :todo/got* {:title "stored"})"#,
            r#"(t:2 :todo/got* {:title "alone"})"#,
            "(t:3 :todo/got* {})",
        ],
    ),
    (
        "(query (deduce (my:row :my/row* {:n (count ?x)})) (?t :todo/title ?x :in %))",
        &["{:n 3}"],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t :n (count ?x)})) (?t :todo/title _ :in _) (?t :todo/title ?x :in %))",
        &["{:t t:1 :n 2}", "{:t t:2 :n 1}"],
    ),
    (
        "(query (deduce (my:row :my/row* {:n ?n})) (?t :todo/there true) (?t :todo/tag* ?x :in %) (?n = (count ?x)))",
        &["{:n 3}"],
    ),
    (
        "(query (deduce (my:row :my/row* {:x ?x})) (?t :todo/title ?each :in %) (?x = (max ?each)))",
        &[r#"{:x "stored"}"#],
    ),
    (
        "(?t :todo/tag* (max ?x) :in %)",
        &[r#"(t:1 :todo/tag* "b")"#, r#"(t:1 :todo/tag* "c")"#],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t})) (?t :todo/there true) (unless (?t :todo/title _ :in %)))",
        &["{:t t:3}"],
    ),
    (
        r#"(query (deduce (my:row :my/row* {:t ?t})) (?t :todo/there true) (unless (?t :todo/tag* "c" :in %)))"#,
        &["{:t t:2}", "{:t t:3}"],
    ),
    (
        r#"(rule (deduce (?t :todo/seen "bare")) (?t :todo/there true) (unless (?t :todo/title _ :in %)))
         (?t :todo/seen ?x)"#,
        &[r#"(t:3 :todo/seen "bare")"#],
    ),
    (
        "(rule (deduce (?t :todo/seen* ?x)) (?t :todo/title ?x :in %))
         (?t :todo/seen* ?x)",
        &[
            r#"(t:1 :todo/seen* "here")"#,
            r#"(t:1 :todo/seen* "stored")"#,
            r#"(t:2 :todo/seen* "alone")"#,
        ],
    ),
    (
        "(rule (deduce (?t :todo/seen (min ?x))) (?t :todo/title ?x :in %))
         (?t :todo/seen ?x)",
        &[r#"(t:1 :todo/seen "here")"#, r#"(t:2 :todo/seen "alone")"#],
    ),
    (
        "(rule (deduce (?t :todo/size (count ?x))) (?t :todo/there true) (?t :todo/title ?x :in %))
         (?t :todo/size ?n)",
        &[
            "(t:1 :todo/size 2)",
            "(t:2 :todo/size 1)",
            "(t:3 :todo/size 0)",
        ],
    ),
    // What a rule deduces is in a layer, and is found there, by name or not.
    (
        "(rule (deduce (?t :todo/seen* ?x :in :session)) (?t :todo/title ?x))
         (?t :todo/seen* ?x :in %)",
        &[r#"(t:1 :todo/seen* "stored")"#],
    ),
    (
        "(t:1 :todo/view {:html ?h} :in %)",
        &[r#"(t:1 :todo/view {:html [:p "stored"]})"#],
    ),
    // A rule that writes, each layer's value a match.
    (
        "(rule (_ :todo/poke! {:item ?t}) (?t :todo/title ?x :in %) (assert (?t :todo/seen* ?x)))
         (:todo/poke! {:item t:1})
         (?t :todo/seen* ?x)",
        &[
            r#"(t:1 :todo/seen* "here")"#,
            r#"(t:1 :todo/seen* "stored")"#,
        ],
    ),
    (
        "(rule (_ :todo/poke! {:item ?t}) (unless (?t :todo/title _ :in %))
           (assert (?t :todo/seen \"none\")))
         (:todo/poke! {:item t:2}) (:todo/poke! {:item t:3})
         (?t :todo/seen ?x)",
        &[r#"(t:3 :todo/seen "none")"#],
    ),
    // A retract takes back what is in each layer.
    (
        "(retract (t:1 :todo/title _ :in %)) (?t :todo/title ?x :in ?at)",
        &[r#"(t:2 :todo/title "alone")"#],
    ),
    (
        r#"(retract (t:1 :todo/tag* "a" :in %)) (?t :todo/tag* ?x :in ?at)"#,
        &[r#"(t:1 :todo/tag* "b")"#, r#"(t:1 :todo/tag* "c")"#],
    ),
];

/// A text refused with either.
const REFUSED: &[&str] = &[
    // One place for several values.
    "(rule (deduce (?t :todo/seen ?x)) (?t :todo/title ?x :in %))",
    "(view/html (?t :todo/view [:b ?x]) (?t :todo/title ?x :in %))",
    "(?t :todo/title (max ?x) :in %)",
    // Under `unless`, which of its values a layer holds.
    r#"(query (deduce (my:row :my/row* {:t ?t})) (?t :todo/there true) (unless (?t :todo/title "stored" :in %)))"#,
    r#"(rule (deduce (?t :todo/seen "other")) (?t :todo/there true)
       (unless (?t :todo/title "stored" :in %)))"#,
];

#[dialog_common::test]
async fn it_reads_as_a_layer_nothing_else_names_does() -> Result<()> {
    let mut wrong = Vec::new();
    for (text, expected) in ACCEPTED {
        for layer in ["_", "?layer"] {
            let text = text.replace('%', layer);
            match answered(&text).await.context(text.clone())? {
                Ok(rows) if rows == *expected => {}
                other => wrong.push(format!("{text}\n  {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_is_refused_as_a_layer_nothing_else_names_is() -> Result<()> {
    let mut wrong = Vec::new();
    for text in REFUSED {
        let [blank, named] = ["_", "?layer"].map(|layer| text.replace('%', layer));
        match (answered(&blank).await?, answered(&named).await?) {
            (Err(one), Err(two)) if discriminant(&one) == discriminant(&two) => {
                session::spoken(&blank, &one.to_string());
                session::spoken(&named, &two.to_string());
            }
            other => wrong.push(format!("{text}\n  {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The one rule `text` is, beside what [`HELD`] declares.
async fn rule(text: &str) -> Result<Entity> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(HELD).await?;
    let checked = notebook.check(text);
    let rule = checked.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this()),
        Step::Induce(rule) => Some(rule.this()),
        _ => None,
    });
    rule.with_context(|| format!("{text}: {:?}", checked.diagnostics()))
}

/// The two spellings are one rule, and not the one that elects.
#[dialog_common::test]
async fn it_is_one_rule_with_either() -> Result<()> {
    for text in [
        "(rule (deduce (?t :todo/seen* ?x)) (?t :todo/title ?x :in %))",
        "(rule (deduce (?t :todo/seen* ?x)) (?t :todo/tag* ?x :in %))",
        "(rule (deduce (?t :todo/seen \"a\")) (?t :todo/there _) (unless (?t :todo/title _ :in %)))",
        "(rule (_ :todo/poke! {:item ?t}) (?t :todo/title ?x :in %) (assert (?t :todo/seen* ?x)))",
    ] {
        let [blank, named] = ["_", "?layer"].map(|layer| text.replace('%', layer));
        assert_eq!(rule(&blank).await?, rule(&named).await?, "{text}");
    }
    assert_ne!(
        rule("(rule (deduce (?t :todo/seen* ?x)) (?t :todo/title ?x :in _))").await?,
        rule(ELECTS).await?
    );
    Ok(())
}

/// What an earlier build made of `(rule (deduce (?t :todo/seen* ?x))
/// (?t :todo/title ?x :in _))`, as its stored form says it.
const STORED: &str = r#"(deduce {:version "1"
    :when #{(_ dialog/claim-one {:the :app.todo/title :of ?1 :is (text ?0)})}
    :assert #{(_ dialog/claim-many {:the :app.todo/seen :of ?1 :is ?0})}})"#;

/// The text of it today.
const ELECTS: &str = "(rule (deduce (?t :todo/seen* ?x)) \
    (_ claim-one {:the :app.todo/title :of ?t :is (text ?x)}))";

/// A notebook that the rule of the definition `stored` arrived in from a peer,
/// and the rule's entity.
async fn holding(stored: &str) -> Result<(Notebook, Entity)> {
    let named = NamedDefinition::of(&parse(stored)?[0].value()?)?;
    let stored = named.entity().clone();
    let mut changes = Changes::new();
    for (the, is) in [
        ("dialog.rule/source", named.value().clone()),
        (
            "dialog.rule/derives",
            Value::Entity("on:app.todo/seen".parse()?),
        ),
    ] {
        changes.associate(the.parse()?, stored.clone(), is, Cardinality::Many);
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(HELD).await?;
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok((notebook, stored))
}

/// The text the rule `stored` is shown in.
async fn shown(notebook: &mut Notebook, stored: &Entity) -> Result<String> {
    let (rows, _) = notebook
        .submit(&format!("({stored} :syntax ?form)"))
        .await?;
    let shown = rows[0]
        .strip_prefix(&format!("({stored} :syntax "))
        .and_then(|row| row.strip_suffix(')'))
        .map(|form| form.trim_start_matches(['\'', '`']))
        .with_context(|| rows[0].clone())?;
    Ok(shown.to_string())
}

/// A rule an earlier build stored keeps its name and elects one value across
/// every layer, the newest, in a read and where the read is kept open. It is
/// shown in a text that saves as that rule, and not as `:in _`, which is
/// another one.
#[dialog_common::test]
async fn it_goes_on_electing_by_a_rule_stored_with_a_blank() -> Result<()> {
    let (mut notebook, stored) = holding(STORED).await?;
    assert_eq!(rule(ELECTS).await?, stored);

    let (mut rows, _) = notebook.submit("(?t :todo/seen* ?x)").await?;
    rows.sort();
    assert_eq!(
        rows,
        [
            r#"(t:1 :todo/seen* "here")"#,
            r#"(t:2 :todo/seen* "alone")"#
        ]
    );
    let shown = shown(&mut notebook, &stored).await?;
    assert!(shown.contains("(_ claim-one {"), "{shown}");
    assert!(!shown.contains(":in _"), "{shown}");
    assert_eq!(rule(&shown).await?, stored, "{shown}");
    Ok(())
}

/// What an earlier build made of `(rule (deduce (?t :todo/seen* ?x))
/// (?t :todo/tag* ?x :in ?layer))`: a starred read held the variable of a layer
/// that nothing else names, where one written today holds `_`.
const STORED_STARRED: &str = r#"(deduce {:version "1"
    :when #{(?2 dialog/claim-many {:the :app.todo/tag :of ?0 :is (text ?1)})}
    :assert #{(_ dialog/claim-many {:the :app.todo/seen :of ?0 :is ?1})}})"#;

/// Such a rule is shown in a text that saves as that rule too.
#[dialog_common::test]
async fn it_shows_a_starred_read_stored_with_a_layer_as_the_rule_it_is() -> Result<()> {
    let (mut notebook, stored) = holding(STORED_STARRED).await?;
    let text =
        |layer: &str| format!("(rule (deduce (?t :todo/seen* ?x)) (?t :todo/tag* ?x :in {layer}))");
    assert_eq!(rule(&text("_")).await?, rule(&text("?layer")).await?);
    assert_ne!(rule(&text("_")).await?, stored);
    let shown = shown(&mut notebook, &stored).await?;
    assert!(shown.contains("claim-many {"), "{shown}");
    assert_eq!(rule(&shown).await?, stored, "{shown}");
    Ok(())
}

/// An entry read in any layer is each layer's too where a rule concludes
/// entries of the same collection, and where it is joined with another.
#[dialog_common::test]
async fn it_reads_an_entry_of_each_layer_beside_a_rule_that_concludes_entries() -> Result<()> {
    for rule in [
        "",
        r#"(rule (deduce (?x :m/entry {"first" ?v})) (?x :m/from ?v))"#,
        "(rule (deduce (?x :m/entry {?k ?v})) (?x :m/key ?k) (?x :m/from ?v))",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                r#"(concept :m/field :the xyz.m.field :as {keyword any})
                   (concept :m/entry :the xyz.m.field :as {text any})
                   (concept :m/key :the xyz.m/key :as text)
                   (concept :m/from :the xyz.m/from :as any)"#,
            )
            .await?;
        if !rule.is_empty() {
            notebook.submit(rule).await?;
        }
        notebook
            .submit(
                "(assert (x:0 :m/field {:first 1})) (assert (x:0 :m/field {:second 7}))
                 (assert (x:0 :m/field {:first 2} :in :session))",
            )
            .await?;
        for layer in ["_", "?layer"] {
            for (head, beside, expected) in [
                ("[?x ?v]", "", ["[x:0 1]", "[x:0 2]"]),
                (
                    "[?x ?v ?w]",
                    "(?x :m/field {:second ?w})",
                    ["[x:0 1 7]", "[x:0 2 7]"],
                ),
            ] {
                let select = format!(
                    "(query (deduce (my:row :my/row* {head})) (?x :m/field {{:first ?v}} :in {layer}) {beside})"
                );
                let (mut rows, _) = notebook.submit(&select).await?;
                rows.sort();
                assert_eq!(rows, expected, "{rule} {select}");
            }
        }
    }
    Ok(())
}
