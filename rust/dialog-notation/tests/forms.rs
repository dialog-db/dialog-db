//! The forms over facts in the agreed spelling
//! (`design/relations/haiku/guide.md`): `assert*` and `retract*` refused,
//! attributes after a head, formulas and constraints, `concept` named
//! in the spelling of a fact, a concept reading another, keyed
//! collections, and a relation named by a variable refused. And the
//! whole of `tests/fixtures/haiku-todo.clj` run, as far as it is
//! accepted.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Checked, Error, Segment, Step, parse_document};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A grocery list, and two commands whose payloads are records of
/// several members.
const CLAIMS: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/count :the demo.grocery/count :as natural)
(concept :grocery/note :the demo.grocery/note :as text)
(concept :list/title :the demo.list/title :as text)
(concept :list/slot :the demo.list.slot :as {text entity})
(concept :grocery/add :the demo.grocery/add :as {:list entity :title text})
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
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
            "(induce {:when   #{(_ :grocery/add! {:list ?list :title ?title})}
                      :assert #{(?list :list/title* ?title)}})",
        )
        .await?;
    notebook
        .submit(
            r#"(:grocery/add! {:list list:a :title "milk"})
               (:grocery/add! {:list list:b :title "eggs"})"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/title* ?t))").await?,
        [
            r#"(list:a :list/title* "milk")"#,
            r#"(list:b :list/title* "eggs")"#,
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
            r#"(concept :grocery/card :the demo.grocery/card
                 :as {:title text :done boolean})
               (induce {:when   #{(?i :grocery/name ?n :grocery/done ?d)
                                  (unless (?i :grocery/card _))}
                        :assert #{(?i :grocery/card {:title ?n :done ?d})}})
               (assert (item:1 :grocery/name "milk" :grocery/done false))"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/card {:title ?t}))").await?,
        [r#"(item:1 :grocery/card {:done false :title "milk"})"#]
    );
    Ok(())
}

/// An effect writes several heads over one body; an `induce` takes
/// several back, and takes back what its premises match.
#[dialog_common::test]
async fn it_writes_and_takes_back_several_heads_over_one_body() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(rule (_ :grocery/add! {:list ?list :title ?title})
                 @name :grocery/add
                 ({:list ?list :title ?title} entity-from ?item)
                 (assert (?item :grocery/name ?title :grocery/done false))
                 (assert (?list :list/title* ?title)))
               (induce {:when    #{(_ :grocery/toggle! {:item ?item})}
                        :retract #{(?item :grocery/done false)
                                   (?item :grocery/note* "new")}})
               (induce {:when    #{(?list :list/title* ?title)
                                   (?item :grocery/name ?title :grocery/done true)}
                        :retract #{(?list :list/title* ?title)}})"#,
        )
        .await?;
    notebook
        .submit(r#"(:grocery/add! {:list list:a :title "milk"})"#)
        .await?;
    let items = rows(&mut notebook, "(select (?i :grocery/name ?n))").await?;
    assert_eq!(items.len(), 1, "{items:?}");
    let item = items[0]
        .trim_start_matches('(')
        .split_whitespace()
        .next()
        .expect("the item's entity")
        .to_string();
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        [format!("({item} :grocery/done false)")]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/title* ?t))").await?,
        [r#"(list:a :list/title* "milk")"#]
    );
    notebook
        .submit(&format!(
            r#"(assert ({item} :grocery/note* "new"))
               (:grocery/toggle! {{:item {item}}})"#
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

/// `assert*` and `retract*` are no longer written, each fact being
/// written in a form of its own; a head that is no fact is refused.
#[dialog_common::test]
fn it_refuses_a_starred_write_and_a_head_that_is_no_fact() -> Result<()> {
    for (text, word, one) in [
        (
            "(assert* [(i:1 :grocery/done true)])",
            "`assert*`",
            "assert",
        ),
        ("(assert* (i:1 :grocery/done true))", "`assert*`", "assert"),
        (
            "(retract* [(i:1 :grocery/done true)])",
            "`retract*`",
            "retract",
        ),
    ] {
        let refused = refusals(text)?;
        assert!(
            matches!(refused.as_slice(), [Error::Retired(form, instead)]
                if form == word && instead.contains(&format!("`({one} …)`"))),
            "{text}: {refused:?}"
        );
    }
    let refused = refusals(
        "(induce {:when   #{(?i :grocery/name \"x\")}
                                     :assert #{(?i :grocery/done)}})",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("is no fact")),
        "{refused:?}"
    );
    Ok(())
}

/// The rules `text` compiles to, by their entities, after `CLAIMS`, and
/// how many facts it writes beside them.
fn compiled(text: &str) -> Result<(Vec<String>, usize)> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{CLAIMS}\n{text}"));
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

/// The form a refused `deduce` or `deduce*` is told to be written as is taken
/// in its place, whatever the shape of the old one: one head or several, a
/// record of several relations, no subject, a number tied by `=`, a name.
/// Written with the map its author meant, it is one rule with it.
#[dialog_common::test]
fn it_takes_the_form_a_refused_deduce_is_told_to_be() -> Result<()> {
    const EACH: &str = "deduce*";
    const NOTE: &str = "(?i :grocery/note* ?n)";
    const NAME: &str = "(?i :grocery/name ?n)";
    let map = |heads: &str, premises: &str| {
        format!("(deduce {{:when #{{{premises}}} :assert #{{{heads}}}}})")
    };
    let added = "(:grocery/add {:list ?i :title ?n})";
    let counted = "(?i :grocery/count ?c)";
    let tied = format!("{NAME} {counted} (?c = 2)");
    let text = format!("{NAME} (?n = \"milk\")");
    let listed = "(?l :list/title* ?n)";
    let both = "(?i :grocery/note* ?n :grocery/done true)";
    // What is written, and the rule meant by it.
    let cases = [
        (format!("(deduce {NOTE} {NAME})"), map(NOTE, NAME)),
        (format!("({EACH} [{NOTE}] {NAME})"), map(NOTE, NAME)),
        (format!("({EACH} {NOTE} {NAME})"), map(NOTE, NAME)),
        (
            format!("({EACH} [{NOTE} {listed}] {NAME} (?l :list/title* ?n))"),
            map(&format!("{NOTE} {listed}"), &format!("{NAME} {listed}")),
        ),
        (
            format!("(deduce {both} {NAME})"),
            map(&format!("{NOTE} (?i :grocery/done true)"), NAME),
        ),
        (format!("(deduce {added} {NAME})"), map(added, NAME)),
        (format!("(deduce {NOTE} {tied})"), map(NOTE, &tied)),
        (format!("({EACH} [{NOTE}] {tied})"), map(NOTE, &tied)),
        (format!("(deduce {NOTE} {text})"), map(NOTE, &text)),
        (format!("({EACH} [{NOTE}] {text})"), map(NOTE, &text)),
        (
            format!("(deduce {NOTE} :name :app/noted {NAME})"),
            map(NOTE, NAME),
        ),
    ];
    for (written, meant) in cases {
        let refused = refusals(&written)?;
        let [Error::Retired(_, instead)] = refused.as_slice() else {
            panic!("{written}: {refused:?}");
        };
        let told = instead.split('`').nth(1).unwrap_or_default();
        assert_eq!(
            compiled(told)?.0,
            compiled(&meant)?.0,
            "{written}: {instead}"
        );
        // A `deduce*` kept its `=`, and what is written now does not.
        let moved = written.starts_with("(deduce*") && written.contains("\"milk\"");
        assert_eq!(!instead.contains("the same rule"), moved, "{instead}");
        assert_eq!(told.contains("@name :app/noted"), written.contains(":name"));
    }
    Ok(())
}

/// Pairs of a definition are about it and no part of what it is: the
/// rule is the one written without them. `:description` is what the
/// comment above a form is sugar for, so the two say the same. What a rule
/// is called is said beside its form (`tests/said_of_definitions.rs`).
#[dialog_common::test]
fn it_keeps_the_attributes_after_a_head_out_of_the_rule() -> Result<()> {
    let bare = "(induce {:when   #{(_ :grocery/add! {:list ?l :title ?t})}
                         :assert #{(?l :list/title* ?t)}})";
    let commented = "; Adds a title.
(induce {:when   #{(_ :grocery/add! {:list ?l :title ?t})}
         :assert #{(?l :list/title* ?t)}})";
    let attributed = "(induce {:when   #{(_ :grocery/add! {:list ?l :title ?t})}
                         :assert #{(?l :list/title* ?t)}
                         :description \"Adds a title.\"})";
    let (rules, facts) = compiled(bare)?;
    assert_eq!(rules.len(), 1, "{rules:?}");
    assert_eq!(facts, 0);
    let described = compiled(commented)?;
    assert_eq!(described.0, rules);
    assert_eq!(compiled(attributed)?, described);
    Ok(())
}

/// A formula is `(input name output)`: one input bare, several as a
/// record. A constraint is `(?a = ?b)`, `(unless (?a = ?b))`, `(?a < ?b)`. A
/// toggle reads the command, the flag, and asserts its negation.
#[dialog_common::test]
async fn it_reads_formulas_and_constraints_in_the_agreed_spelling() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/done false :grocery/count 2))
               (assert (item:2 :grocery/name "eggs" :grocery/done true :grocery/count 12))
               (rule (_ :grocery/toggle! {:item ?item})
                 @name :grocery/toggle
                 (?item :grocery/done ?done)
                 (?done boolean-not ?flipped)
                 (assert (?item :grocery/done ?flipped)))"#,
        )
        .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/count ?c) (?i :grocery/count ?c)
               ({:of ?c :with 1} math-sum ?more) (?more < 10))"
        )
        .await?,
        ["(item:1 :grocery/count 2)"]
    );
    assert_eq!(
        rows(
            &mut notebook,
            r#"(select (?i :grocery/name ?n) (?i :grocery/name ?n) (unless (?n = "milk")))"#
        )
        .await?,
        [r#"(item:2 :grocery/name "eggs")"#]
    );
    assert_eq!(
        rows(
            &mut notebook,
            r#"(select (?i :grocery/name ?n) (?i :grocery/name ?n) (?n = "milk"))"#
        )
        .await?,
        [r#"(item:1 :grocery/name "milk")"#]
    );
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        ["(item:1 :grocery/done true)", "(item:2 :grocery/done true)"]
    );
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        [
            "(item:1 :grocery/done false)",
            "(item:2 :grocery/done true)"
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
    let expected = [r#"(item:1 :grocery/name "milk")"#];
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
        matches!(refused.as_slice(), [Error::UnknownFormula(_, name, _)] if name == "text/reverse"),
        "{refused:?}"
    );
    let refused = refusals(
        "(induce {:when   #{(?i :grocery/name ?n)
                            ({?n ?i} entity-from ?e)}
                  :assert #{(?e :grocery/done true)}})",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("key is not a name")),
        "{refused:?}"
    );
    let refused = refusals(
        "(induce {:when   #{(?i :grocery/name ?n)
                                               (?n count ?c)}
                                     :assert #{(?i :grocery/count ?c)}})",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Unsupported(message)] if message.contains("say what is counted, `(?l :list/item* ?t) (?n = (count ?t))`")),
        "{refused:?}"
    );
    let refused =
        refusals("(select (?i :grocery/count ?c) (?i :grocery/count ?c) (?c boolean-and ?d))")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("give them as a record")),
        "{refused:?}"
    );
    Ok(())
}

/// A concept named in the spelling of a fact derives into the claim
/// declared for it, whose value is the record of its members, one value
/// (the maintainer, 2026-12-06); a use of it names some of the members,
/// and is answered the record. Another concept reads it, a member
/// given as a constant.
#[dialog_common::test]
async fn it_reads_a_concept_named_in_the_spelling_of_a_fact() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(concept :grocery/item :the demo.grocery/item
                 :as {:name text :done boolean})
               (rule (deduce (?item :grocery/item {:name ?name :done ?done}))
                 (?item :grocery/name ?name :grocery/done ?done))
               (assert (item:1 :grocery/name "milk" :grocery/done false))
               (assert (item:2 :grocery/name "eggs" :grocery/done true))
               (concept :grocery/open :the demo.grocery/open :as text)
               (rule (deduce (?item :grocery/open ?name))
                 (?item :grocery/item {:name ?name :done false}))"#,
        )
        .await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?item :grocery/item {:done false}))"
        )
        .await?,
        [r#"(item:1 :grocery/item {:done false :name "milk"})"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?item :grocery/open ?name))").await?,
        [r#"(item:1 :grocery/open "milk")"#]
    );
    // A claim is its name and its signature: a concept of a name a claim
    // has, with another value type, declares a second claim of that
    // name, and a use whose terms fit both is refused, naming both.
    let refused = refusals(
        "(concept :grocery/name :the demo.grocery/name-done :as {:done boolean})
         (rule (deduce (?item :grocery/name {:done ?d})) (?item :grocery/done ?d))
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
            r#"(list:a :list/slot {"first" item:1})"#,
            r#"(list:a :list/slot {"second" item:3})"#,
        ]
    );
    let refused = refusals("(concept :list/by-item :the demo.list/by-item :as {entity text})")?;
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
        "(induce {:when   #{(:inbox ?command ?payload)}
                  :assert #{(?t :grocery/note* \"invoked\")}})",
        "(induce {:when   #{(item:1 ?relation ?value)}
                  :assert #{(?l :list/title* \"done\")}})",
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
    let analyzer = Analyzer::new()?;
    let checked = check_forms(&analyzer, text);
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
/// `:todo/create!` invocation, under it, and puts it on the list, its
/// concepts answer, and its commands to mark a todo done and to rename
/// one take effect (`tests/commands.rs` follows each invocation).
#[dialog_common::test]
async fn it_runs_the_haiku_todo_list_on_its_own_data() -> Result<()> {
    // The todos `:todo/add` derives from the two `:todo/create!`
    // invocations.
    const MILK: &str = "id:2nJkdMfiFegmNPemVxGsnG7hZNaWt1vW59Ljf4LsC3sV";
    const PLUMBER: &str = "id:FGR5X2jSnCkobRto7DSwK1Xos8cFndG35iR1sLjnSz6R";
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(&accepted_forms()?).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/name ?n))").await?,
        [r#"(list:home :list/name "Home")"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
        [
            format!(r#"({MILK} :todo/title "Buy milk")"#),
            format!(r#"({PLUMBER} :todo/title "Call the plumber")"#),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/item {?p ?t}))").await?,
        [
            format!(r#"(list:home :list/item {{"a" {MILK}}})"#),
            format!(r#"(list:home :list/item {{"b" {PLUMBER}}})"#),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/open {:title ?x}))").await?,
        [
            format!(r#"({MILK} :todo/open {{:title "Buy milk"}})"#),
            format!(r#"({PLUMBER} :todo/open {{:title "Call the plumber"}})"#),
        ]
    );
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?l :list/entry* {:position ?p :todo ?t :title ?x}))"
        )
        .await?,
        [
            format!(r#"(list:home :list/entry* {{:position "a" :title "Buy milk" :todo {MILK}}})"#),
            format!(
                r#"(list:home :list/entry* {{:position "b" :title "Call the plumber" :todo {PLUMBER}}})"#
            ),
        ]
    );
    // `:todo/card` answers each todo whole, asked by two of its members;
    // neither has a due date (`tests/pages.rs` asks it with one).
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?t :todo/card {:title ?x :status ?s}))"
        )
        .await?,
        [
            format!(r#"({MILK} :todo/card {{:status :todo :tags #{{}} :title "Buy milk"}})"#),
            format!(
                r#"({PLUMBER} :todo/card {{:status :todo :tags #{{}} :title "Call the plumber"}})"#
            ),
        ]
    );
    // Marking the milk done takes it off what is open.
    notebook
        .submit(&format!("(:todo/complete! {{:todo {MILK}}})"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/status ?s))").await?,
        [
            format!("({MILK} :todo/status :done)"),
            format!("({PLUMBER} :todo/status :todo)"),
        ]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/open {:title ?x}))").await?,
        [format!(
            r#"({PLUMBER} :todo/open {{:title "Call the plumber"}})"#
        )]
    );
    // Renaming is made under its invocation, as adding is.
    notebook
        .submit(&format!(
            r#"(:todo/rename! {{:todo {PLUMBER} :title "Call Mario"}})"#
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
        [
            format!(r#"({MILK} :todo/title "Buy milk")"#),
            format!(r#"({PLUMBER} :todo/title "Call Mario")"#),
        ]
    );
    Ok(())
}

/// A concept refused only once it is compiled leaves nothing behind for the
/// other forms, in whatever order they are written: what the claim of its
/// name allows is written, in the same document and in a later one, and a
/// form that reads what only the concept would have defined is refused.
#[dialog_common::test]
fn it_leaves_nothing_of_a_concept_that_is_refused_late() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&check(
        &analyzer,
        "(concept :c/i :the app.c/i :as integer) (concept :k/w :the app.k/w :as any)",
    ));
    let refused = "(rule (deduce (?x :k/u {:l ?v})) (?x :k/s* {:n ?v}))";
    let write = "(assert (x:1 :k/u 1))";
    let forms = [
        "(concept :k/u :the app.k/s :as any)",
        refused,
        "(concept :k/s :the demo.k/s :as {:m integer :n integer})
         (rule (deduce (?x :k/s* {:m ?v :n ?w})) (?x :c/i ?v) (?x :c/i ?w))",
        write,
    ];
    let said = |checked: &Checked, text: &str| -> Vec<(String, Error)> {
        let trees = parse_document(text).trees;
        let refusals = checked.refusals().filter_map(|said| {
            let Some(Segment::Item(at)) = said.path.first() else {
                return None;
            };
            Some((trees[*at].to_string(), said.refusal.clone()?))
        });
        refusals.collect()
    };
    for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2], [2, 3, 1, 0]] {
        let text = order.map(|at| forms[at]).join("\n");
        let checked = check_forms(&analyzer, &text);
        let refusals = said(&checked, &text);
        assert!(
            matches!(&refusals[..], [(form, Error::Shape(dialog_notation::view::shape::ShapeError::Undetermined(_)))] if form == refused),
            "{text}: {refusals:?}"
        );
        assert!(
            checked
                .steps()
                .iter()
                .any(|step| matches!(step, Step::Assert(_)))
        );
        let mut later = analyzer.clone();
        later.applied(&checked);
        assert_eq!(check(&later, write).refusals().count(), 0, "{text}");
    }
    let reads = "(rule (deduce (?x :k/w ?v)) (?x :k/u {:l ?v}))";
    for order in [[1, 2, 4], [4, 2, 1], [2, 4, 1]] {
        let text = order.map(|at| if at == 4 { reads } else { forms[at] });
        let text = text.join("\n");
        let refusals = said(&check_forms(&analyzer, &text), &text);
        assert_eq!(refusals.len(), 2, "{text}: {refusals:?}");
        let of = refusals.iter().find(|(form, _)| form == reads);
        assert!(
            matches!(of, Some((_, Error::Undeclared(name))) if name == ":k/u"),
            "{text}: {of:?}"
        );
    }
    Ok(())
}

/// Each of a chain of views is refused for the one before it, whose
/// relation it reads, and says so of that one alone. A form that reads the
/// chain goes with it, one that reads none of it stands, and one whose
/// relation another definition still gives stands too.
#[dialog_common::test]
fn it_refuses_a_chain_of_views_link_by_link() -> Result<()> {
    let length = 200;
    let mut text = String::from(
        "(concept :c/base :the xyz.c/base :as text)
         (concept :c/two :the xyz.c/two :as any)
         (rule (deduce (?x :c/two ?v)) (?x :c/link0 {:html ?v}))
         (rule (deduce (?x :c/two ?v)) (?x :c/base ?v))
         (concept :c/reader :the xyz.c/reader :as any)
         (rule (deduce (?x :c/reader ?v)) (?x :c/two ?v))
         (view/html (?x :c/link0 [:p ?v]) (?x :c/nowhere ?v))",
    );
    for at in 1..length {
        text += &format!(
            " (view/html (?x :c/link{at} [:p ?v]) (?x :c/link{} {{:html ?v}}))",
            at - 1
        );
    }
    let checked = check_forms(
        &Analyzer::new()?.with_policies(dialog_html::policies()),
        &text,
    );
    let refused: Vec<(Vec<Segment>, String)> = checked
        .refusals()
        .map(|refusal| {
            let said = refusal.message.split(' ').next().unwrap_or_default();
            assert!(
                matches!(refusal.refusal, Some(Error::Undeclared(..))),
                "{refusal:?}"
            );
            (refusal.path[..1].to_vec(), said.to_string())
        })
        .collect();
    let mut expected = vec![
        (vec![Segment::Item(2)], ":c/link0".to_string()),
        (vec![Segment::Item(6)], ":c/nowhere".to_string()),
    ];
    expected
        .extend((1..length).map(|at| (vec![Segment::Item(at + 6)], format!(":c/link{}", at - 1))));
    assert_eq!(refused, expected);
    assert_eq!(checked.steps().len(), 2, "the second `two` and its reader");
    Ok(())
}
