//! The forms over facts in the agreed spelling
//! (`design/relations/haiku/guide.md`): `assert*` and `retract*`,
//! attributes after a head, formulas and constraints, `concept` and
//! `query` named in the spelling of a fact, keyed collections, and a
//! relation named by a variable refused. And the whole of
//! `tests/fixtures/haiku-todo.clj` run, as far as it is accepted.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Segment, Step, check, check_forms, parse_document};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A grocery list, and two commands whose payloads are records of
/// several members.
const CLAIMS: &str = r#"
(claim (:grocery/name text)
  {:the :demo.grocery/name :cardinality :one})
(claim (:grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})
(claim (:grocery/count natural)
  {:the :demo.grocery/count :cardinality :one})
(claim (:grocery/note* text)
  {:the :demo.grocery/note :cardinality :many})
(claim (:list/title* text)
  {:the :demo.list/title :cardinality :many})
(claim (:list/slot {text entity})
  {:the :demo.list.slot :cardinality :one})
(command (:grocery/add {:list entity :title text})
  {:the :demo.grocery/add})
(command (:grocery/toggle {:item entity})
  {:the :demo.grocery/toggle})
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

/// A notebook holding `CLAIMS`.
async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    Ok(notebook)
}

/// The rows `select` answers in `notebook`.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// A claim whose value is a record keeps each fact's record whole: two
/// commands of different payloads issued in one commit are read back as
/// two records, each with its own members, never crossed.
#[dialog_common::test]
async fn it_keeps_the_record_of_each_command_whole() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            "(assert (?list :list/title* ?title)
               (_ :grocery/add {:list ?list :title ?title}))",
        )
        .await?;
    notebook
        .submit(
            r#"(:grocery/add {:list list:a :title "milk"})
               (:grocery/add {:list list:b :title "eggs"})"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/title* ?t))").await?,
        [
            r#"(demo.list list:a title: "milk")"#,
            r#"(demo.list list:b title: "eggs")"#,
        ]
    );
    Ok(())
}

/// A rule that writes a record builds it from what its premises bind.
#[dialog_common::test]
async fn it_writes_a_record_a_rule_builds() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(claim (:grocery/card {:title text :done boolean})
                 {:the :demo.grocery/card :cardinality :one})
               (assert (?i :grocery/card {:title ?n :done ?d})
                 (?i :grocery/name ?n :grocery/done ?d))
               (assert (item:1 :grocery/name "milk" :grocery/done false))"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/card {:title ?t}))").await?,
        [r#"(demo.grocery item:1 card: {:done false :title "milk"})"#]
    );
    Ok(())
}

/// `assert*` writes several heads over one body, a rule each; `retract*`
/// takes several back; `retract` with premises is a rule that takes back
/// what they match.
#[dialog_common::test]
async fn it_writes_and_takes_back_several_heads_over_one_body() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(assert* [(?item :grocery/name ?title :grocery/done false)
                         (?list :list/title* ?title)]
                 :name :grocery/add
                 (_ :grocery/add {:list ?list :title ?title})
                 ({:list ?list :title ?title} entity/from ?item))
               (retract* [(?item :grocery/done false)
                          (?item :grocery/note* "new")]
                 (_ :grocery/toggle {:item ?item}))
               (retract (?list :list/title* ?title)
                 (?list :list/title* ?title)
                 (?item :grocery/name ?title :grocery/done true))"#,
        )
        .await?;
    notebook
        .submit(r#"(:grocery/add {:list list:a :title "milk"})"#)
        .await?;
    let items = rows(&mut notebook, "(select (?i :grocery/name ?n))").await?;
    assert_eq!(items.len(), 1, "{items:?}");
    let item = items[0]
        .split_whitespace()
        .nth(1)
        .expect("the item's entity")
        .to_string();
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        [format!("(demo.grocery {item} done: false)")]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/title* ?t))").await?,
        [r#"(demo.list list:a title: "milk")"#]
    );
    notebook
        .submit(&format!(
            r#"(assert ({item} :grocery/note* "new"))
               (:grocery/toggle {{:item {item}}})"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        Vec::<String>::new()
    );
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/note* ?n))").await?,
        Vec::<String>::new()
    );
    notebook
        .submit(&format!("(assert ({item} :grocery/done true))"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/title* ?t))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// `assert*` takes its heads in a list, and each is a fact.
#[dialog_common::test]
fn it_refuses_starred_heads_not_in_a_list() -> Result<()> {
    let refused = refusals("(assert* (?i :grocery/done true) (?i :grocery/name \"x\"))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("in a list")),
        "{refused:?}"
    );
    let refused = refusals("(assert* [(xyz.a/b of: ?i is: 1)] (?i :grocery/name \"x\"))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("is no fact")),
        "{refused:?}"
    );
    Ok(())
}

/// The rules `text` compiles to, by their entities, after `CLAIMS`, and
/// how many facts it writes beside them.
fn compiled(text: &str) -> Result<(Vec<String>, usize)> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{text}"));
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let mut rules = Vec::new();
    let mut facts = 0;
    for step in checked.steps() {
        match step {
            Step::Induce(rule) => rules.push(format!("induce {}", rule.this())),
            Step::Deduce(rule) => rules.push(format!("deduce {}", rule.this())),
            Step::Assert(_) => facts += 1,
            _ => {}
        }
    }
    Ok((rules, facts))
}

/// Pairs after a head are about the definition and no part of what it
/// is: the rule is the one written without them. `:description` is what
/// the comment above a form is sugar for, so the two say the same, and
/// `:name` is carried to the compile step's result and stored nowhere
/// yet (`tests/phases.rs`).
#[dialog_common::test]
fn it_keeps_the_attributes_after_a_head_out_of_the_rule() -> Result<()> {
    let bare = "(assert (?l :list/title* ?t) (_ :grocery/add {:list ?l :title ?t}))";
    let commented = "; Adds a title.
(assert (?l :list/title* ?t) (_ :grocery/add {:list ?l :title ?t}))";
    let attributed = "(assert (?l :list/title* ?t) :name :list/add :description \"Adds a title.\"
       (_ :grocery/add {:list ?l :title ?t}))";
    let (rules, facts) = compiled(bare)?;
    assert_eq!(rules.len(), 1, "{rules:?}");
    assert_eq!(facts, 0);
    let described = compiled(commented)?;
    assert_eq!(described.0, rules);
    assert_eq!(compiled(attributed)?, described);
    Ok(())
}

/// A formula is `(input name output)`: one input bare, several as a
/// record. A constraint is `(?a = ?b)`, `(?a != ?b)`, `(?a < ?b)`. A
/// toggle reads the command, the flag, and asserts its negation.
#[dialog_common::test]
async fn it_reads_formulas_and_constraints_in_the_agreed_spelling() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/done false :grocery/count 2))
               (assert (item:2 :grocery/name "eggs" :grocery/done true :grocery/count 12))
               (assert (?item :grocery/done ?flipped)
                 :name :grocery/toggle
                 (_ :grocery/toggle {:item ?item})
                 (?item :grocery/done ?done)
                 (?done boolean/not ?flipped))"#,
        )
        .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/count ?c) (?i :grocery/count ?c)
               ({:of ?c :with 1} math/sum ?more) (?more < 10))"
        )
        .await?,
        ["(demo.grocery item:1 count: 2)"]
    );
    assert_eq!(
        rows(
            &mut notebook,
            r#"(select (?i :grocery/name ?n) (?i :grocery/name ?n) (?n != "milk"))"#
        )
        .await?,
        [r#"(demo.grocery item:2 name: "eggs")"#]
    );
    assert_eq!(
        rows(
            &mut notebook,
            r#"(select (?i :grocery/name ?n) (?i :grocery/name ?n) (?n = "milk"))"#
        )
        .await?,
        [r#"(demo.grocery item:1 name: "milk")"#]
    );
    notebook.submit("(:grocery/toggle {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        [
            "(demo.grocery item:1 done: true)",
            "(demo.grocery item:2 done: true)"
        ]
    );
    notebook.submit("(:grocery/toggle {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        [
            "(demo.grocery item:1 done: false)",
            "(demo.grocery item:2 done: true)"
        ]
    );
    Ok(())
}

/// A select's first fact is read as well as reported, beside the facts
/// after it: two reads of one subject answer the rows both hold, and
/// writing the report again as a premise answers the same. Before, the
/// report was no premise, so `(select (?i :grocery/name ?n) (?i
/// :grocery/count ?c))` was refused at check, "the report holds ?n,
/// which no premise binds".
#[dialog_common::test]
async fn it_reads_the_fact_a_select_reports_beside_its_other_facts() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/count 2))
               (assert (item:2 :grocery/name "eggs"))"#,
        )
        .await?;
    let expected = [r#"(demo.grocery item:1 name: "milk")"#];
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/name ?n) (?i :grocery/count ?c))"
        )
        .await?,
        expected
    );
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/name ?n) (?i :grocery/name ?n) (?i :grocery/count ?c))"
        )
        .await?,
        expected
    );
    Ok(())
}

/// What a formula of the agreed spelling cannot say is refused, each
/// for its reason.
#[dialog_common::test]
fn it_refuses_the_formulas_it_does_not_know() -> Result<()> {
    let refused =
        refusals("(select (?i :grocery/name ?n) (?i :grocery/name ?n) (?n text/reverse ?r))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("the formula text/reverse")),
        "{refused:?}"
    );
    let refused = refusals(
        "(assert (?e :grocery/done true) (?i :grocery/name ?n) ({?n ?i} entity/from ?e))",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("key is not a name")),
        "{refused:?}"
    );
    let refused = refusals("(assert (?i :grocery/count ?c) (?i :grocery/name ?n) (?n count ?c))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("a count of rows")),
        "{refused:?}"
    );
    let refused =
        refusals("(select (?i :grocery/count ?c) (?i :grocery/count ?c) (?c boolean/and ?d))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("give them as a record")),
        "{refused:?}"
    );
    Ok(())
}

/// A concept named in the spelling of a fact derives into the claim
/// declared for it, whose value is the record of its members, one value
/// (the maintainer, 2026-12-06); a use of it names some of the members,
/// and is answered the record.
#[dialog_common::test]
async fn it_reads_a_concept_named_in_the_spelling_of_a_fact() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(claim (:grocery/item {:name text :done boolean})
                 {:the :demo.grocery/item})
               (concept (?item :grocery/item {:name ?name :done ?done})
                 (?item :grocery/name ?name :grocery/done ?done))
               (assert (item:1 :grocery/name "milk" :grocery/done false))
               (assert (item:2 :grocery/name "eggs" :grocery/done true))
               (query (?item :grocery/open ?name)
                 (?item :grocery/item {:name ?name :done false}))"#,
        )
        .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?item :grocery/item {:done false}))"
        )
        .await?,
        [r#"(demo.grocery item:1 item: {:done false :name "milk"})"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?item :grocery/open ?name))").await?,
        [r#"(grocery/open item:1 is: "milk")"#]
    );
    // A query computes its answer, and is not written.
    let refused = refusals(
        "(query (?item :grocery/open ?name) (?item :grocery/name ?name))
         (assert (item:3 :grocery/open \"x\"))",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("a query's answer is not written")),
        "{refused:?}"
    );
    // A claim is its name and its signature: a concept of a name a claim
    // has, with another value type, declares a second claim of that
    // name, and a use whose terms fit both is refused, naming both.
    let refused = refusals(
        "(claim (:grocery/name {:done boolean})
           {:the :demo.grocery/name-done})
         (concept (?item :grocery/name {:done ?d}) (?item :grocery/done ?d))
         (select (?item :grocery/name ?n))",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Several(_, heads, _)] if heads.len() == 2),
        "{refused:?}"
    );
    Ok(())
}

/// A keyed collection keeps an entry a key, and a later entry at the
/// same key replaces it; a key of another type is refused.
#[dialog_common::test]
async fn it_keeps_a_keyed_collection_an_entry_a_key() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(assert (list:a :list/slot {"first" item:1}))
               (assert (list:a :list/slot {"second" item:2}))"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (list:a :list/slot {"second" item:3}))"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/slot {?key ?item}))").await?,
        [
            "(demo.list.slot list:a first: item:1)",
            "(demo.list.slot list:a second: item:3)",
        ]
    );
    let refused = refusals(
        "(claim (:list/by-item {entity text}) {:the :demo.list/by-item :cardinality :one})",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("a key is `text`, `keyword` or `position`")),
        "{refused:?}"
    );
    Ok(())
}

/// A relation is named by a keyword: a premise naming it by a
/// variable is refused, on a named subject as on any other, and nothing
/// ranges it over the claims known when it is compiled.
#[dialog_common::test]
fn it_refuses_a_relation_named_by_a_variable() -> Result<()> {
    for text in [
        "(assert (?t :grocery/note* \"invoked\") (:inbox ?command ?payload))",
        "(assert (?l :list/title* \"done\") (item:1 ?relation ?value))",
    ] {
        let refused = refusals(text)?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("names its relation by ?")),
            "{text}: {refused:?}"
        );
    }
    Ok(())
}

/// The forms of `tests/fixtures/haiku-todo.clj` this step accepts, as
/// one document: the text of each, in order.
fn accepted_forms() -> Result<String> {
    let text = include_str!("fixtures/haiku-todo.clj");
    let parsed = parse_document(text);
    let mut analyzer = Analyzer::new()?;
    let checked = check_forms(&mut analyzer, text);
    let lines: Vec<&str> = text.lines().collect();
    let mut kept = String::new();
    for (at, _) in parsed.trees.iter().enumerate() {
        if checked
            .refusals()
            .any(|diagnostic| diagnostic.path.first() == Some(&Segment::Item(at)))
        {
            continue;
        }
        let span = parsed
            .written
            .span(&[Segment::Item(at)])
            .ok_or_else(|| anyhow::anyhow!("a place for form {at}"))?;
        kept.push_str(&lines[span.start.line as usize..=span.end.line as usize].join("\n"));
        kept.push('\n');
    }
    Ok(kept)
}

/// The todo list run on its own data: `:todo/add` makes a todo of each
/// `:todo/create` invocation, under it, and puts it on the list, its
/// queries answer, and its commands to mark a todo done and to rename
/// one take effect (`tests/commands.rs` follows each invocation).
#[dialog_common::test]
async fn it_runs_the_haiku_todo_list_on_its_own_data() -> Result<()> {
    // The todos `:todo/add` derives from the two `:todo/create`
    // invocations.
    const MILK: &str = "id:2nJkdMfiFegmNPemVxGsnG7hZNaWt1vW59Ljf4LsC3sV";
    const PLUMBER: &str = "id:FGR5X2jSnCkobRto7DSwK1Xos8cFndG35iR1sLjnSz6R";
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(&accepted_forms()?).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/name ?n))").await?,
        [r#"(app.list list:home name: "Home")"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
        [
            format!(r#"(app.todo {MILK} title: "Buy milk")"#),
            format!(r#"(app.todo {PLUMBER} title: "Call the plumber")"#),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/item {?p ?t}))").await?,
        [
            format!("(app.list.item list:home a: {MILK})"),
            format!("(app.list.item list:home b: {PLUMBER})"),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/open {:title ?x}))").await?,
        [
            format!(r#"(todo/open {MILK} is: {{:title "Buy milk"}})"#),
            format!(r#"(todo/open {PLUMBER} is: {{:title "Call the plumber"}})"#),
        ]
    );
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?l :list/entry {:position ?p :todo ?t :title ?x}))"
        )
        .await?,
        [
            format!(
                r#"(list/entry list:home is: {{:position "a" :todo {MILK} :title "Buy milk"}})"#
            ),
            format!(
                r#"(list/entry list:home is: {{:position "b" :todo {PLUMBER} :title "Call the plumber"}})"#
            ),
        ]
    );
    // `:todo/card` answers each todo, asked by two of its members; neither
    // has a due date (`tests/pages.rs` asks it with one).
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?t :todo/card {:title ?x :status ?s}))"
        )
        .await?,
        [
            format!(r#"(todo/card {MILK} is: {{:title "Buy milk" :status :todo}})"#),
            format!(r#"(todo/card {PLUMBER} is: {{:title "Call the plumber" :status :todo}})"#),
        ]
    );
    // Marking the milk done takes it off what is open.
    notebook
        .submit(&format!("(:todo/complete {{:todo {MILK}}})"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/status ?s))").await?,
        [
            format!("(app.todo {MILK} status: :done)"),
            format!("(app.todo {PLUMBER} status: :todo)"),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/open {:title ?x}))").await?,
        [format!(
            r#"(todo/open {PLUMBER} is: {{:title "Call the plumber"}})"#
        )]
    );
    // Renaming is made under its invocation, as adding is.
    notebook
        .submit(&format!(
            r#"(:todo/rename {{:todo {PLUMBER} :title "Call Mario"}})"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
        [
            format!(r#"(app.todo {MILK} title: "Buy milk")"#),
            format!(r#"(app.todo {PLUMBER} title: "Call Mario")"#),
        ]
    );
    Ok(())
}
