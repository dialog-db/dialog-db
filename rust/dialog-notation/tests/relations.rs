//! The agreed spelling of a fact, `(subject :relation value)`, and
//! `claim`, the form that declares a relation
//! (`design/relations/haiku/guide.md`). A fact is read and written as a
//! fact of the attribute its claim keeps it under, with the claim's type,
//! cardinality and layer; a relation no claim declares is refused.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Error, Segment, Step, parse_document};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A grocery list: a name, whether it is done, tags, a record of a card
/// with an optional note, and a command, its subject derived, that marks
/// one picked.
const CLAIMS: &str = r#"
; A grocery item's name.
(claim (:grocery/name text)
  {:the :demo.grocery/name :cardinality :one})

; Whether it has been picked up.
(claim (:grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})

; Labels. An item can have several.
(claim (:grocery/tag* text)
  {:the :demo.grocery/tag :cardinality :many})

; How an item is shown.
(claim (:grocery/card {:title text :note (option text)})
  {:the :demo.grocery/card :cardinality :one})

; Marking an item done. A command: it wakes rules and is not kept.
(claim (:grocery/pick {:item entity})
  {:the :demo.grocery/pick})
"#;

/// The refusals `text`, after `CLAIMS`, meets.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{CLAIMS}\n{text}"));
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Facts written in the agreed spelling are read back by a premise in
/// it: one fact of several relations, a relation of many values, a
/// record by the members a read names, and a rule that a command fires.
#[dialog_common::test]
async fn it_reads_back_facts_written_in_the_agreed_spelling() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            r#"
(assert (item:1 :grocery/name "milk" :grocery/done false
                :grocery/tag* "dairy" :grocery/tag* "cold"))
(assert (item:2 :grocery/name "eggs" :grocery/done true))
(assert (item:1 :grocery/card {:title "Milk"}))

; Picking an item marks it done.
(effect (_ :grocery/pick! {:item ?item})
  @name :grocery/mark-picked

  (assert (?item :grocery/done true)))
"#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/name ?n :grocery/done false))")
            .await?
            .0,
        [r#"(item:1 :grocery/name "milk" :grocery/done false)"#]
    );
    assert_eq!(
        notebook.submit("(select (?i :grocery/tag* ?t))").await?.0,
        [
            r#"(item:1 :grocery/tag* "cold")"#,
            r#"(item:1 :grocery/tag* "dairy")"#
        ]
    );
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/card {:title ?t}))")
            .await?
            .0,
        [r#"(item:1 :grocery/card {:title "Milk"})"#]
    );
    notebook.submit("(:grocery/pick! {:item item:1})").await?;
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(item:1 :grocery/done true)", "(item:2 :grocery/done true)"]
    );
    Ok(())
}

/// The rules `text` compiles to, by their entities, after `claims`.
fn rules(claims: &str, text: &str) -> Result<Vec<String>> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{claims}\n{text}"));
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Induce(rule) => Some(format!("induce {}", rule.this())),
            Step::Deduce(rule) => Some(format!("deduce {}", rule.this())),
            _ => None,
        })
        .collect())
}

/// A rule written in the agreed spelling, its head and its premises,
/// compiles to the engine rule its primitive form does: the same entity.
/// Written as an `induce` of short names, and as a derived `(deduce fact
/// premise…)`; written as an effect, it is the rule labeled with its name
/// and trigger, another entity. (The older spelling's compiler ties a
/// constant in a head with an equality among the premises, a body of
/// its own; a write here holds the constant.)
#[dialog_common::test]
fn it_compiles_a_rule_in_the_agreed_spelling_to_the_rule_of_its_primitive_form() -> Result<()> {
    let older_induce = "(induce
         {:when   #{(:channel claim-one {:the :demo.grocery/pick :of _ :is {:item (entity ?item) ... _}})
                    (:memory claim-one {:the :demo.grocery/name :of ?item :is (text ?name)})}
          :assert #{(:memory claim-one {:the :demo.grocery/done :of ?item :is true})}})";
    let agreed_rule = "(induce {:when   #{(_ :grocery/pick! {:item ?item})
                                          (?item :grocery/name ?name)}
                                :assert #{(?item :grocery/done true)}})";
    let agreed_effect = "(effect (_ :grocery/pick! {:item ?item})
       @name :grocery/mark-picked
       (?item :grocery/name ?name)
       (assert (?item :grocery/done true)))";
    let older = rules(CLAIMS, older_induce)?;
    assert_eq!(older.len(), 1, "{older:?}");
    assert!(older[0].starts_with("induce rule:"), "{older:?}");
    assert_eq!(rules(CLAIMS, agreed_rule)?, older);
    let labeled = rules(CLAIMS, agreed_effect)?;
    assert!(
        matches!(labeled.as_slice(), [rule] if rule.starts_with("induce rule:") && *rule != older[0]),
        "{labeled:?}"
    );

    let older_deduce = r#"(deduce
         {:when   #{(:memory claim-one {:the :demo.grocery/done :of ?i :is true})}
          :assert #{(_ claim-many {:the :demo.grocery/tag :of ?i :is "done"})}})"#;
    let agreed_deduce = "(deduce (?i :grocery/tag* \"done\") (?i :grocery/done true))";
    let older = rules(CLAIMS, older_deduce)?;
    assert_eq!(older.len(), 1, "{older:?}");
    assert!(older[0].starts_with("deduce rule:"), "{older:?}");
    assert_eq!(rules(CLAIMS, agreed_deduce)?, older);
    Ok(())
}

/// A fact of several relations as a head is one rule over the
/// premises, a write a relation: the rule `deduce*` makes of the facts
/// written apart, and not the rules each relation alone makes.
#[dialog_common::test]
fn it_makes_one_rule_of_a_head_of_several() -> Result<()> {
    let both = rules(
        CLAIMS,
        "(deduce (?i :grocery/tag* \"done\" :grocery/name \"x\") (?i :grocery/done true))",
    )?;
    assert_eq!(both.len(), 1, "{both:?}");
    assert_eq!(
        rules(
            CLAIMS,
            "(deduce* [(?i :grocery/tag* \"done\") (?i :grocery/name \"x\")] (?i :grocery/done true))",
        )?,
        both
    );
    let tag = rules(
        CLAIMS,
        "(deduce (?i :grocery/tag* \"done\") (?i :grocery/done true))",
    )?;
    assert_ne!(tag, both);
    Ok(())
}

/// A fact whose relation no claim declares is refused, naming the
/// relation, at the relation as written.
#[dialog_common::test]
fn it_refuses_a_relation_no_claim_declares_where_it_is_written() -> Result<()> {
    let text = format!("{CLAIMS}\n(select (?i :grocery/name ?n\n  :grocery/price ?p))");
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &text);
    let refused: Vec<_> = checked.refusals().collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(
        matches!(&refused[0].refusal, Some(Error::Undeclared(name)) if name == ":grocery/price"),
        "{refused:?}"
    );
    let span = refused[0].span.expect("a place");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        &lines[span.start.line as usize][span.start.column as usize..],
        ":grocery/price ?p))"
    );
    // Nor is it known from an earlier document unless it was claimed.
    assert!(matches!(
        refusals("(assert (item:1 :grocery/price 3))")?.as_slice(),
        [Error::Undeclared(name)] if name == ":grocery/price"
    ));
    Ok(())
}

/// What a claim says of its facts is held: every fact names its
/// entity, the members of a record, and that a write names every member
/// not typed `(option …)`. A relation named by a variable is refused, and a type
/// not built yet is refused as not supported.
#[dialog_common::test]
fn it_refuses_what_a_claim_does_not_say() -> Result<()> {
    // A fact with no entity in a premise reads the relation of any
    // subject, of any claim, a command's or not (C34): `(:grocery/card
    // {:title "x"})` reads as `(_ :grocery/card {:title "x"})`, as a
    // command's reads as `(_ :grocery/pick! {:item item:1})`
    // (`tests/star.rs`).
    assert!(
        refusals(
            "(induce {:when   #{(:grocery/card {:title \"x\"})}
                           :assert #{(item:1 :grocery/done true)}})"
        )?
        .is_empty()
    );
    assert_eq!(
        rules(
            CLAIMS,
            "(induce {:when   #{(:grocery/card {:title \"x\"})}
                      :assert #{(item:1 :grocery/done true)}})"
        )?,
        rules(
            CLAIMS,
            "(induce {:when   #{(_ :grocery/card {:title \"x\"})}
                      :assert #{(item:1 :grocery/done true)}})"
        )?
    );
    assert!(
        refusals(
            "(induce {:when   #{(:grocery/pick! {:item item:1})}
                           :assert #{(item:1 :grocery/done true)}})"
        )?
        .is_empty()
    );
    let refused = refusals("(assert (item:1 :grocery/card {:note \"x\"}))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("with no `:title`")),
        "{refused:?}"
    );
    let refused = refusals("(select (?i :grocery/card {:colour ?c}))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("the member :colour")),
        "{refused:?}"
    );
    let refused = refusals("(select (:inbox ?relation ?value))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("names its relation by ?relation")),
        "{refused:?}"
    );
    // A member that may be missing is read `(option ?n)`
    // (`tests/phases.rs` reads one back, present and absent).
    assert!(refusals("(select (?i :grocery/card {:title ?t :note (option ?n)}))")?.is_empty());
    let refused = refusals(
        "(claim (:grocery/aisles (list text)) {:the :demo.grocery/aisles :cardinality :one})",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("(list …)")),
        "{refused:?}"
    );
    let refused = refusals("(claim (:grocery/size text) {:the :size :cardinality :one})")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("dotted domain")),
        "{refused:?}"
    );
    // A claim is its name and its signature: two claims of one name and
    // two value types are both kept (`tests/phases.rs` resolves a use to
    // each).
    assert!(
        refusals(
            "(claim (:grocery/size text) {:the :demo.grocery/size :cardinality :one})
             (claim (:grocery/size natural) {:the :demo.grocery/size-n :cardinality :one})",
        )?
        .is_empty()
    );
    Ok(())
}

/// The claims `text` declares, as the analyzer declares them, of the
/// short name `name`.
fn declared(text: &str, name: &str) -> Result<Vec<dialog_notation::phase::Claim>> {
    let mut relations = dialog_notation::phase::Relations::new();
    let refused =
        dialog_notation::phase::declare(&dialog_notation::phase::read(text)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    Ok(relations.claims(name).to_vec())
}

/// A claim's head is its short name applied to its value's type,
/// `(:grocery/done boolean)`, the shape of a command's. A claim is shown
/// back in its head, and what it shows reads as the same claim and shows
/// back unchanged. A claim written with its members in order is shown as
/// it was written.
#[dialog_common::test]
fn it_shows_a_claim_back_in_its_head() -> Result<()> {
    for (name, new) in CLAIM_HEADS {
        let [written] = declared(new, name)?.try_into().expect("one claim");
        let shown = written.form.to_string();
        assert!(shown.starts_with(&format!("(claim (:{name} ")), "{shown}");
        let [again] = declared(&shown, name)?.try_into().expect("one claim");
        assert_eq!(again, written, "{shown}");
        assert_eq!(again.form.to_string(), shown);
    }
    // Written in the head with its members in order, it shows back as
    // written, to the character.
    let card = "(claim (:grocery/card {:note (option text) :title text}) \
                {:the :demo.grocery/card :cardinality :one})";
    assert_eq!(declared(card, "grocery/card")?[0].form.to_string(), card);
    Ok(())
}

/// The claims [`it_shows_a_claim_back_in_its_head`] and
/// [`it_reads_a_claim_in_the_older_head_as_the_same_claim`] read: a
/// relation's short name and the claim in its head.
const CLAIM_HEADS: [(&str, &str); 6] = [
    (
        "grocery/done",
        "(claim (:grocery/done boolean) {:the :demo.grocery/done :cardinality :one})",
    ),
    (
        "grocery/card",
        "(claim (:grocery/card {:note (option text) :title text})
           {:the :demo.grocery/card :cardinality :one})",
    ),
    (
        "doc/meta",
        "(claim (:doc/meta {:text text}) {:the :demo.doc/meta :cardinality :one})",
    ),
    (
        "list/item",
        "(claim (:list/item {text entity}) {:the :app.list.item :cardinality :one})",
    ),
    (
        "todo/status",
        "(claim (:todo/status [:todo :done]) {:the :app.todo/status :cardinality :one})",
    ),
    (
        "html/render*",
        "(claim (:html/render* any) {:the :app.html/render :cardinality :many})",
    ),
];

/// A claim names a short relation and keeps its facts under the
/// attribute `:the` says: a relation named in full in its head is refused
/// at the name, saying so (the maintainer, 2026-12-07: "you should not be
/// able to claim full names is kind of the point"). Nothing is declared,
/// and a document that writes such a claim writes nothing.
#[dialog_common::test]
async fn it_refuses_a_claim_of_a_relation_named_in_full() -> Result<()> {
    for claim in
        ["(claim (:demo.grocery/done boolean) {:the :demo.grocery/done :cardinality :one})"]
    {
        let refused = refusals(claim)?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(message)]
                if message.contains("names the relation :demo.grocery/done in full")
                    && message.contains("a claim names a short relation")
                    && message.contains("`:the`")
                    && message.contains("(claim :grocery/done :the demo.grocery/done :as boolean)")
                    && !message.contains("(entity")),
            "{refused:?}"
        );
        // At the name as written.
        let analyzer = Analyzer::new()?;
        let checked = check(&analyzer, claim);
        let [diagnostic] = checked
            .refusals()
            .collect::<Vec<_>>()
            .try_into()
            .expect("one");
        assert_eq!(
            diagnostic.form.as_ref().map(ToString::to_string).as_deref(),
            Some(":demo.grocery/done"),
            "{claim}"
        );
        // Nothing declared.
        let mut relations = dialog_notation::phase::Relations::new();
        let refused =
            dialog_notation::phase::declare(&dialog_notation::phase::read(claim)?, &mut relations);
        assert!(
            matches!(refused.as_slice(), [(_, (_, Error::Refused(_)))]),
            "{refused:?}"
        );
        assert!(relations.claims("demo.grocery/done").is_empty());

        // Nothing written: the document is refused whole, the fact
        // beside the claim with it.
        let mut notebook = Notebook::open().await?;
        let submitted = notebook
            .submitted(&format!(
                "{claim}\n(assert (item:1 :demo.grocery/done true))"
            ))
            .await;
        assert!(
            submitted.as_ref().is_err_and(|error| matches!(
                error.downcast_ref::<Error>(),
                Some(Error::Refused(message)) if message.contains("in full")
            )),
            "{submitted:?}"
        );
        notebook
            .submit(
                "(claim (:grocery/done boolean) {:the :demo.grocery/done :cardinality :one})
                 (claim (:other/done boolean) {:the :demo.other/done :cardinality :one})",
            )
            .await?;
        assert!(
            notebook
                .submit("(select (?i :grocery/done ?d))")
                .await?
                .0
                .is_empty()
        );
        assert!(
            notebook
                .submit("(select (?i :other/done ?d))")
                .await?
                .0
                .is_empty()
        );
    }
    // A concept or a view written in full declares its own claim of the
    // full name, and is not refused: the claim is the expansion's, not
    // one the document writes (`tests/phases.rs`).
    assert!(
        refusals(
            "(concept (?item :demo.grocery/entry {:name ?name}) (?item :grocery/name ?name))"
        )?
        .is_empty()
    );
    Ok(())
}

/// What became of each top-level form of `design/relations/haiku/todo.clj`
/// as this step reads it, its views under the HTML renderer's policy:
/// accepted, or refused and by which error. 26 of 26: the list's page,
/// a view that repeats markup once per row, `... #{X}`, and the todo's
/// page are accepted and asked (`tests/pages.rs`), as is `:todo/card`.
#[dialog_common::test]
fn it_reads_the_forms_of_the_haiku_todo_list_it_can() -> Result<()> {
    let text = include_str!("fixtures/haiku-todo.clj");
    let parsed = parse_document(text);
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check_forms(&analyzer, text);
    let mut table: Vec<(usize, String)> = Vec::new();
    // What the reader refused, by the line it starts on.
    for diagnostic in &parsed.diagnostics {
        let line = diagnostic
            .span
            .map(|span| span.start.line as usize + 1)
            .unwrap_or(0);
        table.push((line, "read".into()));
    }
    for (at, _) in parsed.trees.iter().enumerate() {
        let line = parsed
            .written
            .span(&[Segment::Item(at)])
            .map(|span| span.start.line as usize + 1)
            .unwrap_or(0);
        let refusal = checked.refusals().find_map(|diagnostic| {
            (diagnostic.path.first() == Some(&Segment::Item(at)))
                .then(|| diagnostic.refusal.clone())
                .flatten()
        });
        let outcome = match refusal {
            None => "accepted".to_string(),
            Some(Error::Undeclared(name)) => format!("undeclared {name}"),
            Some(Error::Unsupported(_)) => "unsupported".into(),
            Some(Error::Unknown(_)) => "unknown".into(),
            Some(other) => format!("{other:?}"),
        };
        table.push((line, outcome));
    }
    table.sort();
    let table: Vec<(usize, &str)> = table
        .iter()
        .map(|(line, said)| (*line, said.as_str()))
        .collect();
    assert_eq!(
        table,
        [
            (9, "accepted"),   // claim :command/status
            (13, "accepted"),  // claim :route/path
            (17, "accepted"),  // claim :site/param {keyword any}
            (24, "accepted"),  // claim :todo/title
            (28, "accepted"),  // claim :todo/status
            (32, "accepted"),  // claim :todo/due
            (36, "accepted"),  // claim :todo/tag
            (41, "accepted"),  // claim :list/item {text entity}
            (45, "accepted"),  // claim :list/name
            (51, "accepted"),  // claim :todo/card
            (55, "accepted"),  // query :todo/card, asked in tests/pages.rs
            (61, "accepted"),  // claim :todo/open
            (64, "accepted"),  // query :todo/open
            (67, "accepted"),  // claim :list/entry
            (70, "accepted"),  // query :list/entry
            (74, "accepted"),  // claim :list/remaining
            (77, "accepted"),  // query :list/remaining: (?count count ?todo)
            (93, "accepted"),  // claim :todo/create, its subject derived
            (100, "accepted"), // send :todo/create!
            (109, "accepted"), // claim :todo/complete
            (113, "accepted"), // effect :todo/complete!
            (119, "accepted"), // claim :todo/rename
            (123, "accepted"), // effect :todo/rename!
            (138, "accepted"), // claim :list/page
            (141, "accepted"), // view :list/page: ... #{X} repeats markup
            (150, "accepted"), // claim :todo/page
            (153, "accepted"), // view :todo/page, a handler in its markup
            (163, "accepted"), // assert :list/name
            (165, "accepted"), // send :todo/create!
            (166, "accepted"), // send :todo/create!
        ]
    );
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    Ok(())
}
