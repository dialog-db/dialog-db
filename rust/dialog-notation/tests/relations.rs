//! The agreed spelling of a fact, `(subject :relation value)`, and
//! `claim`, the form that declares a relation
//! (`design/relations/haiku/guide.md`). A fact is read and written as a
//! fact of the attribute its claim keeps it under, with the claim's type,
//! cardinality and layer; a relation no claim declares is refused.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Segment, Step, check, check_forms, parse_document};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A grocery list: a name, whether it is done, tags, a record of a card
/// with an optional note, and a command, its subject derived, that marks
/// one picked.
const CLAIMS: &str = r#"
; A grocery item's name.
(claim (entity :grocery/name text)
  {:the :demo.grocery/name :cardinality :one})

; Whether it has been picked up.
(claim (entity :grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})

; Labels. An item can have several.
(claim (entity :grocery/tag text)
  {:the :demo.grocery/tag :cardinality :many})

; How an item is shown.
(claim (entity :grocery/card {:title text :note (option text)})
  {:the :demo.grocery/card :cardinality :one})

; Marking an item done. A command: it wakes rules and is not kept.
(claim (:grocery/pick {:item entity})
  {:the :demo.grocery/pick :cardinality :many :in :control})
"#;

/// The refusals `text`, after `CLAIMS`, meets.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{text}"));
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
                :grocery/tag "dairy" :grocery/tag "cold"))
(assert (item:2 :grocery/name "eggs" :grocery/done true))
(item:1 :grocery/card {:title "Milk"})

; Picking an item marks it done.
(assert (?item :grocery/done true)
  :name :grocery/mark-picked

  (:grocery/pick {:item ?item}))
"#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/name ?n :grocery/done false))")
            .await?
            .0,
        [r#"(demo.grocery item:1 name: "milk")"#]
    );
    assert_eq!(
        notebook.submit("(select (?i :grocery/tag ?t))").await?.0,
        [
            r#"(demo.grocery item:1 tag: "cold")"#,
            r#"(demo.grocery item:1 tag: "dairy")"#
        ]
    );
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/card {:title ?t}))")
            .await?
            .0,
        [r#"(demo.grocery item:1 card: {:title "Milk"})"#]
    );
    notebook.submit("(:grocery/pick {:item item:1})").await?;
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        [
            "(demo.grocery item:1 done: true)",
            "(demo.grocery item:2 done: true)"
        ]
    );
    Ok(())
}

/// The rules `text` compiles to, by their entities, after `claims`.
fn rules(claims: &str, text: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{claims}\n{text}"));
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
/// compiles to the engine rule the same rule in the older spelling does:
/// the same entity. Written with `(rule (assert …) …)`, with `assert`
/// and premises (which, with a head in the agreed spelling, is a rule),
/// and as a derived `(rule fact …)`.
#[dialog_common::test]
fn it_compiles_a_rule_in_the_agreed_spelling_to_the_rule_of_the_older_one() -> Result<()> {
    let older_induce =
        "(rule (assert (demo.grocery/done of: ?item is: true as: :boolean cardinality: :one))
       (demo.grocery/pick of: _ is: {:item ?item} in: :control cardinality: :many)
       (demo.grocery/name of: ?item is: ?name as: :text cardinality: :one))";
    let agreed_rule = "(rule (assert (?item :grocery/done true))
       (:grocery/pick {:item ?item})
       (?item :grocery/name ?name))";
    let agreed_assert = "(assert (?item :grocery/done true)
       :name :grocery/mark-picked
       (:grocery/pick {:item ?item})
       (?item :grocery/name ?name))";
    let older = rules("", older_induce)?;
    assert_eq!(older.len(), 1, "{older:?}");
    assert!(older[0].starts_with("induce rule:"), "{older:?}");
    assert_eq!(rules(CLAIMS, agreed_rule)?, older);
    assert_eq!(rules(CLAIMS, agreed_assert)?, older);

    let older_deduce = "(rule (demo.grocery/tag of: ?i is: \"done\" as: :text cardinality: :many)
       (demo.grocery/done of: ?i is: true as: :boolean cardinality: :one))";
    let agreed_deduce = "(rule (?i :grocery/tag \"done\") (?i :grocery/done true))";
    let older = rules("", older_deduce)?;
    assert_eq!(older.len(), 1, "{older:?}");
    assert!(older[0].starts_with("deduce rule:"), "{older:?}");
    assert_eq!(rules(CLAIMS, agreed_deduce)?, older);
    Ok(())
}

/// A fact of several relations as a head is a rule a relation over the
/// same premises: each is the rule its relation alone makes.
#[dialog_common::test]
fn it_makes_a_rule_a_relation_of_a_head_of_several() -> Result<()> {
    let both = rules(
        CLAIMS,
        "(rule (?i :grocery/tag \"done\" :grocery/name \"x\") (?i :grocery/done true))",
    )?;
    let mut each = rules(
        CLAIMS,
        "(rule (?i :grocery/tag \"done\") (?i :grocery/done true))",
    )?;
    each.extend(rules(
        CLAIMS,
        "(rule (?i :grocery/name \"x\") (?i :grocery/done true))",
    )?);
    assert_eq!(both, each);
    Ok(())
}

/// A fact whose relation no claim declares is refused, naming the
/// relation, at the relation as written.
#[dialog_common::test]
fn it_refuses_a_relation_no_claim_declares_where_it_is_written() -> Result<()> {
    let text = format!("{CLAIMS}\n(select (?i :grocery/name ?n\n  :grocery/price ?p))");
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &text);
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

/// What a claim says of its facts is held: a subject derived, the
/// members of a record, and that a write names every member not typed
/// `(option …)`. A relation named by a variable is refused, and a type
/// not built yet is refused as not supported.
#[dialog_common::test]
fn it_refuses_what_a_claim_does_not_say() -> Result<()> {
    let refused = refusals("(assert (item:1 :grocery/pick {:item item:1}))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Forged(fact)] if fact == "(item:1 :grocery/pick {:item item:1})"),
        "{refused:?}"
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
    let refused = refusals("(select (:invoke! ?relation ?value))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("names its relation by ?relation")),
        "{refused:?}"
    );
    // A member that may be missing is read `(option ?n)`
    // (`tests/phases.rs` reads one back, present and absent).
    assert!(refusals("(select (?i :grocery/card {:title ?t :note (option ?n)}))")?.is_empty());
    let refused = refusals(
        "(claim (entity :grocery/aisles (list text)) {:the :demo.grocery/aisles :cardinality :one})",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("(list …)")),
        "{refused:?}"
    );
    let refused = refusals("(claim (entity :grocery/size text) {:the :size :cardinality :one})")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("dotted domain")),
        "{refused:?}"
    );
    // A claim is its name and its signature: two claims of one name and
    // two value types are both kept (`tests/phases.rs` resolves a use to
    // each).
    assert!(
        refusals(
            "(claim (entity :grocery/size text) {:the :demo.grocery/size :cardinality :one})
             (claim (entity :grocery/size natural) {:the :demo.grocery/size-n :cardinality :one})",
        )?
        .is_empty()
    );
    Ok(())
}

/// What became of each top-level form of `design/relations/haiku/todo.clj`
/// as this step reads it: accepted, or refused and by which error. The
/// table is what the next step widens. 24 of 25 (20 of 23 before the
/// views): the standard library declares `:site/param` and
/// `:html/render`, a count in a query is asked, and the one form refused
/// is the page that repeats markup once per row, `(... X)`.
#[dialog_common::test]
fn it_reads_the_forms_of_the_haiku_todo_list_it_can() -> Result<()> {
    let text = include_str!("fixtures/haiku-todo.clj");
    let parsed = parse_document(text);
    let mut analyzer = Analyzer::new()?;
    let checked = check_forms(&mut analyzer, text);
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
            (9, "accepted"),      // claim :command/status
            (13, "accepted"),     // claim :route/path
            (17, "accepted"),     // claim :site/param {keyword any}
            (22, "accepted"),     // claim :html/render
            (29, "accepted"),     // claim :todo/title
            (33, "accepted"),     // claim :todo/status
            (37, "accepted"),     // claim :todo/due
            (41, "accepted"),     // claim :todo/tag
            (46, "accepted"),     // claim :list/item {text entity}
            (50, "accepted"),     // claim :list/name
            (58, "accepted"),     // query :todo/card (asking it is refused, tests/pages.rs)
            (65, "accepted"),     // query :todo/open
            (69, "accepted"),     // query :list/entry
            (74, "accepted"),     // query :list/remaining: (?count count ?todo)
            (90, "accepted"),     // claim :todo/create, its subject derived
            (97, "accepted"),     // assert* :todo/add, under the invocation
            (106, "accepted"),    // claim :todo/complete
            (110, "accepted"),    // assert :todo/mark-done, the invocation left out
            (116, "accepted"),    // claim :todo/rename
            (120, "accepted"),    // assert* :todo/retitle
            (130, "unsupported"), // query :list/page: (... X) repeats markup
            (143, "accepted"),    // query :todo/page (asking it is refused, as :todo/card)
            (156, "accepted"),    // list:home's name
            (158, "accepted"),    // send :todo/create
            (159, "accepted"),    // send :todo/create
        ]
    );
    // The one refusal: markup repeated once per row, `(... X)`, said at
    // the repeat as written.
    let refused: Vec<_> = checked.refusals().collect();
    let [list_page] = refused.as_slice() else {
        panic!("{refused:?}");
    };
    assert!(
        matches!(&list_page.refusal, Some(Error::Unsupported(message))
            if message.starts_with("(... [:li") && message.contains("repeats its markup")),
        "{list_page:?}"
    );
    Ok(())
}
