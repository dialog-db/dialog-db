//! `...` takes one collection wherever it stands: a variable that holds one,
//! a set, `(distinct ?x)`, or a list, `(list ?x :by ?at)`. A list is another
//! text for the gathering `[... {?at ?x}]` said, so the rules stored before
//! it keep their names.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use anyhow::{Context, Result};
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = "
    (concept :s/has :the demo.s/has :as entity)
    (concept :s/item :the demo.s.item :as {text entity})
    (concept :s/tag :the demo.s/tag :as text)
    (concept :s/any :the demo.s/any :as any)
    (concept :i/name :the demo.i/name :as text)
    (concept :i/at :the demo.i/at :as natural)
    (concept :i/note :the demo.i/note :as (option text))
    (concept :o/a :the demo.o/a :as any)
    (concept :o/b :the demo.o/b :as any)
    (concept :s/view :the demo.s/view :as {:html any})";

const FACTS: &str = r#"
    (assert (s:1 :s/has* i:1)) (assert (s:1 :s/has* i:2))
    (assert (s:1 :s/item* {"b" i:1})) (assert (s:1 :s/item* {"a" i:2}))
    (assert (s:1 :s/item* {"c" i:1}))
    (assert (s:1 :s/tag* "b")) (assert (s:1 :s/tag* "a"))
    (assert (s:1 :s/any [1 2]))
    (assert (i:1 :i/name "Milk")) (assert (i:2 :i/name "Eggs"))
    (assert (i:1 :i/at 5)) (assert (i:2 :i/at 5))"#;

async fn open() -> Result<Notebook> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let mut notebook = Notebook::open_analyzed(analyzer).await?;
    notebook.submit(CLAIMED).await?;
    notebook.submit(FACTS).await?;
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, _) = notebook.submit(text).await.context(text.to_string())?;
    Ok(rows.iter().map(row::value).collect())
}

/// What the shape refuses `text` for.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<ShapeError> {
    let refused = match notebook.submit(text).await {
        Ok(_) => anyhow::bail!("{text} is taken"),
        Err(refused) => refused,
    };
    match refused.downcast_ref::<Error>() {
        Some(Error::Shape(refused)) => Ok(refused.clone()),
        _ => anyhow::bail!("{text} is refused otherwise: {refused:#}"),
    }
}

/// `(deduce HEAD)` of what gives a subject several tags.
fn tagged(value: &str) -> String {
    format!("(rule (deduce (?s :o/a {value})) (?s :s/has* _) (?s :s/tag* ?t))")
}

/// The rules the version before `(list …)` stored for `[... {?at ?n}]`, by
/// their names there.
#[dialog_common::test]
async fn it_stores_a_list_under_the_name_it_had() -> Result<()> {
    let rules = [
        (
            "(rule (deduce (?s :o/a (list ?n :by ?at)))
               (?s :s/has* _) (?s :s/item* {?at ?i}) (?i :i/name ?n))",
            "deduce:1:27B5H3KyJjbF9HuUikx3uao9psz4wHcj7zx5VM72Gaif",
            "(list ?n :by ?at)",
        ),
        (
            "(rule (deduce (?s :o/c {:names (list ?n :by ?at) :n (count ?i)}))
               (?s :s/has* _) (?s :s/item* {?at ?i}) (?i :i/name ?n))",
            "deduce:1:Dg5gmxdznmgV1o7DjBAtmYwChHUd9SCbpqHzJ1Kpztqo",
            ":names (list ?n :by ?at)",
        ),
        (
            "(view/html (?s :s/view [:ul ... (list [:li ?n] :by ?at)])
               (?s :s/has* _) (?s :s/item* {?at ?i}) (?i :i/name ?n))",
            "deduce:1:Dj2DiGCEnFwr7gcAebv7QZp46ApujtGSDLP6zopd1oF1",
            "[:ul ... (list [:li ?n] :by ?at)]",
        ),
    ];
    let mut notebook = open().await?;
    answers(&mut notebook, "(concept :o/c :the demo.o/c :as any)").await?;
    for (rule, name, shown) in rules {
        answers(&mut notebook, rule).await?;
        let stored = answers(&mut notebook, &format!("({name} :syntax ?form)")).await?;
        let [stored] = stored.as_slice() else {
            anyhow::bail!("{rule} is not stored as {name}: {stored:?}");
        };
        assert!(stored.contains(shown), "{stored} shows no {shown}");
        // What is shown, written again, is the same rule.
        let form = stored
            .split_once('\'')
            .map(|(_, form)| &form[..form.len() - 1])
            .context("no form")?;
        answers(&mut notebook, form).await?;
        let rules = answers(&mut notebook, "(?rule :syntax `(rule ... _))").await?;
        let same = rules.iter().filter(|rule| rule.contains(shown)).count();
        assert_eq!(same, 1, "{form} is another rule: {rules:?}");
    }
    Ok(())
}

/// A list that is all a value holds is shown in the names its author gave,
/// with `[... ]` around it and without, which say the same.
#[dialog_common::test]
async fn it_shows_a_list_in_the_names_it_was_written_in() -> Result<()> {
    let rule = |head: &str| {
        format!(
            "(rule (deduce (?s :o/a {head})) (?s :s/has* _) (?s :s/item* {{?at ?i}}) (?i :i/name ?n))"
        )
    };
    let shown = rule("(list ?n :by ?at)");
    for head in ["(list ?n :by ?at)", "[... (list ?n :by ?at)]"] {
        let mut notebook = open().await?;
        answers(&mut notebook, &rule(head)).await?;
        let forms = answers(
            &mut notebook,
            "(query (deduce (my:row :my/row* [?f])) (?r :syntax ?f))",
        )
        .await?;
        assert!(forms.contains(&format!("['{shown}]")), "{head}: {forms:?}");
    }
    Ok(())
}

/// What a tag of several values says at each place `...` stands at, and the
/// line to write.
#[dialog_common::test]
async fn it_refuses_several_values_wherever_a_collection_is_taken() -> Result<()> {
    let mut notebook = open().await?;
    let scattered = [
        tagged("[... ?t]"),
        tagged("[0 ... ?t 9]"),
        tagged("#{... ?t}"),
        tagged("#{0 ... ?t}"),
        tagged("{:tags [... ?t]}"),
        "(rule (deduce (?s :o/a [... ?t])) (?s :s/any* ?t))".into(),
        "(rule (deduce (?s :o/a #{0 ... ?t})) (?s :s/any* ?t))".into(),
        "(rule (deduce (?s :o/a* [... ?t])) (?s :s/tag* ?t))".into(),
        "(query (deduce (my:row :my/row* [... ?t])) (s:1 :s/tag* ?t))".into(),
        "(query (deduce (my:row :my/row* {:tags [... ?t]})) (s:1 :s/tag* ?t))".into(),
    ];
    for text in scattered {
        let refused = refusal(&mut notebook, &text).await?;
        assert!(
            matches!(&refused, ShapeError::Scattered(name) if name == "t"),
            "{text}: {refused}"
        );
        let said = refused.to_string();
        for line in ["`... (distinct ?t)`", "`... (list ?t :by ?at)`"] {
            assert!(said.contains(line), "{said}");
        }
    }
    for shown in ["?t", "[:li ?t]"] {
        let text =
            format!("(view/html (?s :s/view [:ul ... {shown}]) (?s :s/has* _) (?s :s/tag* ?t))");
        let refused = refusal(&mut notebook, &text).await?;
        assert!(matches!(refused, ShapeError::Malformed(_)), "{refused}");
        let said = refused.to_string();
        assert!(
            said.contains("(list ") && said.contains("(distinct "),
            "{said}"
        );
    }
    let record = refusal(&mut notebook, &tagged("{:x 1 ... ?t}")).await?;
    assert!(matches!(record, ShapeError::Undetermined(_)), "{record}");
    assert_eq!(
        answers(&mut notebook, "(s:1 :o/a ?v)").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// One collection is taken at each place: a variable that holds it, a set, a
/// list.
#[dialog_common::test]
async fn it_takes_one_collection_at_every_place() -> Result<()> {
    let held = |value: &str| format!("(rule (deduce (?s :o/a {value})) (?s :s/any ?t))");
    let taken = [
        (held("[... ?t]"), "[1 2]"),
        (held("[0 ... ?t 9]"), "[0 1 2 9]"),
        (held("{:items [... ?t]}"), "{:items [1 2]}"),
        (tagged("[... (distinct ?t)]"), r#"["a" "b"]"#),
        (tagged("#{... (distinct ?t)}"), r#"#{"a" "b"}"#),
        (tagged("(list ?t :by ?t)"), r#"["a" "b"]"#),
        (tagged("[... (list ?t :by ?t)]"), r#"["a" "b"]"#),
        (tagged("[0 ... (list ?t :by ?t) 9]"), r#"[0 "a" "b" 9]"#),
        (
            tagged("{:tags (list [?t] :by ?t)}"),
            r#"{:tags [["a"] ["b"]]}"#,
        ),
    ];
    for (rule, value) in taken {
        let mut notebook = open().await?;
        answers(&mut notebook, &rule).await?;
        assert_eq!(
            answers(&mut notebook, "(?s :o/a ?v)").await?,
            [format!("(s:1 :o/a {value})")],
            "{rule}"
        );
    }
    let mut notebook = open().await?;
    let selects = [
        ("(list ?t :by ?t)", r#"["a" "b"]"#),
        ("[9 ... (list ?t :by ?t)]", r#"[9 "a" "b"]"#),
        ("[9 ... (distinct ?t)]", r#"[9 "a" "b"]"#),
        ("{:tags #{... (distinct ?t)}}", r#"{:tags #{"a" "b"}}"#),
    ];
    for (head, value) in selects {
        let text = format!("(query (deduce (my:row :my/row* {head})) (s:1 :s/tag* ?t))");
        assert_eq!(answers(&mut notebook, &text).await?, [value], "{text}");
    }
    Ok(())
}

/// What is said of a list that can't stand where it does names the line to
/// write.
#[dialog_common::test]
async fn it_refuses_what_is_no_collection_of_that_place() -> Result<()> {
    let mut notebook = open().await?;
    for head in ["[... {?t ?t}]", "{:tags [1 ... {?t ?t}]}"] {
        let refused = refusal(&mut notebook, &tagged(head)).await?;
        assert!(matches!(refused, ShapeError::Keyed { .. }), "{refused}");
        let said = refused.to_string();
        assert!(said.contains("write `... (list ?t :by ?t)`"), "{said}");
    }
    let select = "(query (deduce (my:row :my/row* [... {?t ?t}])) (s:1 :s/tag* ?t))";
    let refused = refusal(&mut notebook, select).await?;
    assert!(matches!(refused, ShapeError::Keyed { .. }), "{refused}");
    let view = "(view/html (?s :s/view [:ul ... {?t [:li ?t]}]) (?s :s/has* _) (?s :s/tag* ?t))";
    let refused = refusal(&mut notebook, view).await?;
    assert!(matches!(refused, ShapeError::Keyed { .. }), "{refused}");
    for head in ["(list ?t)", "(list ?t :by 3)", "[... (list ?t)]"] {
        let refused = refusal(&mut notebook, &tagged(head)).await?;
        assert!(matches!(refused, ShapeError::Unlisted(_)), "{refused}");
    }
    let refused = refusal(&mut notebook, &tagged("#{... (list ?t :by ?t)}")).await?;
    assert!(matches!(refused, ShapeError::ListInSet { .. }), "{refused}");
    for held in ["(distinct ?t)", "(list ?t :by ?t)"] {
        let head = format!("{{:x 1 ... {held}}}");
        let refused = refusal(&mut notebook, &tagged(&head)).await?;
        assert!(matches!(refused, ShapeError::ListInRecord(_)), "{refused}");
    }
    Ok(())
}

/// In markup the rows of a list or a set stand after `...`, and the refusal
/// shows them there.
#[dialog_common::test]
async fn it_asks_for_dots_before_the_rows_of_an_element() -> Result<()> {
    let mut notebook = open().await?;
    let view =
        |markup: &str| format!("(view/html (?s :s/view {markup}) (?s :s/has* _) (?s :s/tag* ?t))");
    for rows in ["(list [:li ?t] :by ?t)", "(distinct [:li ?t])"] {
        for markup in [
            format!("[:ul {rows}]"),
            format!("[:main [:ul {{:class \"all\"}} {rows}]]"),
        ] {
            let refused = refusal(&mut notebook, &view(&markup)).await?;
            assert!(matches!(refused, ShapeError::Undotted(_)), "{refused}");
            let write = format!("[:ul ... {rows}]");
            assert!(refused.to_string().contains(&write), "{refused}");
        }
        answers(&mut notebook, &view(&format!("[:ul ... {rows}]"))).await?;
    }
    Ok(())
}

/// A condition takes no list apart by a key: it is told of `... ?rest`, which
/// reads what the record after `...` was meant to.
#[dialog_common::test]
async fn it_says_how_a_condition_takes_a_list_apart() -> Result<()> {
    let mut notebook = open().await?;
    let conditions = [
        "(rule (deduce (?s :o/a ?a)) (?s :s/any [?a ... {?k ?v}]))",
        "(query (deduce (my:row :my/row* [?a ?v])) (?s :s/any [?a ... {?k ?v}]))",
        "(view/html (?s :s/view [:p ?a]) (?s :s/any [?a ... {?k ?v}]))",
    ];
    for text in conditions {
        let refused = refusal(&mut notebook, text).await?;
        assert!(matches!(refused, ShapeError::KeyedRead(_)), "{refused}");
    }
    let read = "(query (deduce (my:row :my/row* [?a ?item])) (s:1 :s/any [?a ... ?rest]) (?rest collection-member ?item))";
    assert_eq!(answers(&mut notebook, read).await?, ["[1 2]"]);
    // What is concluded beside such a condition is told of the list.
    let head = "(query (deduce (my:row :my/row* [... {?v [?v]}])) (?s :s/any [?v ... ?rest]))";
    let refused = refusal(&mut notebook, head).await?;
    assert!(matches!(refused, ShapeError::Keyed { .. }), "{refused}");
    Ok(())
}

/// The way the refusal of `#{9 ... (distinct ?t)}` names.
#[dialog_common::test]
async fn it_adds_to_a_set_another_rule_gathers() -> Result<()> {
    let mut notebook = open().await?;
    answers(&mut notebook, &tagged("(distinct ?t)")).await?;
    answers(
        &mut notebook,
        "(rule (deduce (?s :o/b #{9 ... ?held})) (?s :o/a ?held))",
    )
    .await?;
    assert_eq!(
        answers(&mut notebook, "(?s :o/b ?v)").await?,
        [r#"(s:1 :o/b #{"a" "b" 9})"#]
    );
    Ok(())
}

/// A record with one entry a variable keys is one anywhere but after `...`.
#[dialog_common::test]
async fn it_reads_a_record_of_one_entry_as_before() -> Result<()> {
    let mut notebook = open().await?;
    assert_eq!(
        answers(&mut notebook, "(s:1 :s/item {\"a\" ?i})").await?,
        ["(s:1 :s/item {\"a\" i:2})"]
    );
    let mut entries = answers(
        &mut notebook,
        "(query (deduce (my:row :my/row* [?k ?n])) (s:1 :s/item* {?k ?i}) (?i :i/name ?n))",
    )
    .await?;
    entries.sort();
    assert_eq!(
        entries,
        [r#"["a" "Eggs"]"#, r#"["b" "Milk"]"#, r#"["c" "Milk"]"#]
    );
    Ok(())
}

/// Two items at one place are both there, and so is one whose place may be
/// missing.
#[dialog_common::test]
async fn it_keeps_what_stands_at_one_place_or_at_none() -> Result<()> {
    for premise in [":i/at ?at", ":i/note (option ?at)"] {
        let mut notebook = open().await?;
        let rule = format!(
            "(rule (deduce (?s :o/a (list ?n :by ?at)))
               (?s :s/has* _) (?s :s/has* ?i) (?i :i/name ?n {premise}))"
        );
        answers(&mut notebook, &rule).await?;
        assert_eq!(
            answers(&mut notebook, "(?s :o/a ?v)").await?,
            [r#"(s:1 :o/a ["Milk" "Eggs"])"#],
            "{premise}"
        );
    }
    Ok(())
}

/// A macro's template holds a list, and the old text is refused in the
/// document that uses the macro with it, nowhere else.
#[dialog_common::test]
async fn it_lists_in_what_a_macro_makes() -> Result<()> {
    let mut notebook = open().await?;
    answers(
        &mut notebook,
        "(rule (deduce (?form :syntax-expansion*
             `(rule (deduce (?s :o/a (list ?t :by ?t))) (?s :s/has* _) (?s ?r ?t))))
           (?form :syntax-form `(shop/listed ?r)))
         (rule (deduce (?form :syntax-expansion*
             `(rule (deduce (?s :o/b ?v)) (?s :s/has* _) (?s :s/tag* ?t))))
           (?form :syntax-form `(shop/shown ?s ?t ?v)))",
    )
    .await?;
    answers(&mut notebook, "(shop/listed :s/tag*)").await?;
    let old = "(shop/shown ?s ?t [... {?t ?t}])";
    let refused = refusal(&mut notebook, old).await?;
    assert!(matches!(refused, ShapeError::Keyed { .. }), "{refused}");
    answers(&mut notebook, "(shop/shown ?s ?t [0 ... (list ?t :by ?t)])").await?;
    let mut shown = answers(&mut notebook, "(?s :o/a ?v) (?s :o/b ?v)").await?;
    shown.sort();
    assert_eq!(
        shown,
        [r#"(s:1 :o/a ["a" "b"])"#, r#"(s:1 :o/b [0 "a" "b"])"#]
    );
    Ok(())
}

/// A program that never read a view's text draws it with its buttons, wherever
/// in a list one stands, and says nothing against the view.
#[dialog_common::test]
async fn it_draws_a_stored_list_with_its_buttons() -> Result<()> {
    let mut notebook = open().await?;
    let sent = "(concept :i/buy :the demo.i/buy :as {:item entity})";
    answers(&mut notebook, sent).await?;
    answers(
        &mut notebook,
        "(view/html (?s :s/view [:ul ... (list [:li ?n [:ol ... (list
             [:li [:button {:onclick (:i/buy! {:item ?i})} ?t]
                  [:a {:onclick {:assert (:i/buy! {:item ?i}) :prevent-default true}} ?t]]
             :by ?t)]] :by ?n)])
           (?s :s/any _) (?s :s/has* ?i) (?i :i/name ?n) (?s :s/tag* ?t))",
    )
    .await?;
    let select = "(?s :s/view ?v)";
    let drawn = answers(&mut notebook, select).await?;
    let item = |name: &str, item: &str| {
        let row = |tag: &str| {
            let sent = format!("(:i/buy! {{:item {item}}})");
            format!(
                r#"[:li [:button {{:onclick {sent}}} "{tag}"] [:a {{:onclick {{:assert {sent} :prevent-default true}}}} "{tag}"]]"#
            )
        };
        format!(r#"[:li "{name}" [:ol {} {}]]"#, row("a"), row("b"))
    };
    let list = format!("[:ul {} {}]", item("Eggs", "i:2"), item("Milk", "i:1"));
    assert_eq!(drawn, [format!("(s:1 :s/view {{:html {list}}})")]);
    notebook.reopen(&[CLAIMED, sent])?;
    let (again, warned) = notebook.submit(select).await?;
    assert_eq!(again, drawn);
    assert!(warned.is_empty(), "{warned:?}");
    Ok(())
}
