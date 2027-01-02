//! Commands. A command is an ordinary claim, `(concept :todo/create
//! …)`, sent and read in the channel by its `!` name (R46). It is sent by
//! writing its name and its payload, `(:todo/create! {…})`, in a rule's
//! conclusion, a handler or as data: the expansion writes the fact of the
//! invocation, an entity derived from the relation and the payload, and
//! that derivation. A rule receives it as any fact, binding the
//! invocation, `(?task :todo/create! {…})`, or writing `_`. The same
//! command with the same payload is the same invocation. Each phase's
//! form, the refusals, and the todo list and the grocery list run on it.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::phase::{self, Core, Definition, Relations};
use dialog_notation::{Analyzer, Error, Segment, Step, Syntax};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The todo list, its commands declared as claims.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// Bob's grocery list, its toggle declared as a claim.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// `text` read as one form.
fn one(text: &str) -> Syntax {
    dialog_notation::parse(text)
        .expect("reads")
        .into_iter()
        .next()
        .expect("one form")
}

/// `text`, a core form, as a phase prints it.
fn core_form(text: &str) -> Syntax {
    Core::read(&one(text))
        .expect("a core form")
        .expect("a core form")
        .form()
}

/// The relations the claims of `text` declare.
fn relations(text: &str) -> Result<Relations> {
    let mut relations = Relations::new();
    let refused = phase::declare(&phase::read(text)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    Ok(relations)
}

/// The forms of `text` that are claims, as one document.
fn claims(text: &str) -> Result<String> {
    Ok(phase::read(text)?
        .iter()
        .filter(|form| matches!(form.applies(), Some("concept" | "command")))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n"))
}

/// `text` expanded and resolved through `relations`, its keys left out.
fn resolved(text: &str, relations: &Relations) -> Result<Syntax, (Vec<Segment>, Error)> {
    let core = phase::expand(&one(text))?.expect("a core form");
    Ok(phase::resolve(&core, relations)?.primitive.bare().form())
}

/// The refusals `text` meets after the claims of `claims`, each with
/// where it is said.
fn refusals(claims: &str, text: &str) -> Result<Vec<(Vec<Segment>, Error)>> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, &format!("{claims}\n{text}"));
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| {
            diagnostic
                .refusal
                .clone()
                .map(|error| (diagnostic.path.clone(), error))
        })
        .collect())
}

/// What `text` compiles to after `claims`: each rule by its entity, and
/// each command issued once.
fn steps(claims: &str, text: &str) -> Result<Vec<String>> {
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
            Step::Issue(statement) => Some(format!("issue {statement:?}")),
            _ => None,
        })
        .collect())
}

/// `form` printed, the invocation the rule `send` names apart,
/// `?invocation[0]`, written as a primitive form writes it.
/// The rows `select` answers.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// A command is an ordinary claim, `(concept :grocery/toggle :the
/// demo.grocery/toggle :as {:item entity})`, kept in no layer, one value a
/// subject as any claim with no star; `(:grocery/toggle! …)` is it in
/// the channel (R46). `command` is no form any more (C1): it is refused
/// as any word nothing defines, `Error::Unknown`, and declares nothing.
#[dialog_common::test]
fn it_declares_a_command_as_an_ordinary_claim() -> Result<()> {
    let claim = "(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})";
    type Declared = (String, String, Option<String>, phase::Selector);
    let declared = |text: &str, name: &str| -> Result<Vec<Declared>> {
        Ok(relations(text)?
            .claims(name)
            .iter()
            .map(|claim| {
                (
                    claim.signature(),
                    claim.the.clone(),
                    claim.layer.clone(),
                    claim.selector(),
                )
            })
            .collect())
    };
    assert_eq!(
        declared(claim, "grocery/toggle")?,
        [(
            "(:grocery/toggle {:item entity})".to_string(),
            "demo.grocery/toggle".to_string(),
            None,
            phase::Selector::One,
        )]
    );
    assert_eq!(
        declared(claim, "grocery/toggle!")?,
        [(
            "(:grocery/toggle! {:item entity})".to_string(),
            "demo.grocery/toggle".to_string(),
            Some("channel".to_string()),
            phase::Selector::One,
        )]
    );
    let text = "(command (:grocery/toggle! {:item entity}) {:the :demo.grocery/toggle})";
    let refused = refusals("", text)?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unknown(_))]),
        "{text}: {refused:?}"
    );
    Ok(())
}

/// A send on its own, `(:grocery/toggle! {:item item:1})`, is a core form
/// as it stands, the `assert` of it, and no rule of the prelude takes it;
/// the entity of its invocation is the resolver's to give. A receive is a
/// fact of the invocation, kept as written.
#[dialog_common::test]
fn it_reads_a_send_as_the_assert_of_it() -> Result<()> {
    let mark = phase::read(TODO)?
        .into_iter()
        .find_map(|form| match form {
            dialog_notation::Syntax::Said(form, said) => said
                .iter()
                .flat_map(|said| &said.values)
                .any(|name| name.as_label() == Some("todo/mark-done"))
                .then_some(*form),
            _ => None,
        })
        .expect("todo/mark-done");
    let core = phase::expand(&mark)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    assert_eq!(
        core.form(),
        core_form(
            r#"(induce {:when   #{(_ :todo/complete! {:todo ?todo})}
                        :assert #{(?todo :todo/status :done)}
                        :on     _
                        :description "No receipt is wanted, so the rule does not bind the invocation."})"#
        )
    );
    let toggle = phase::read(GROCERY)?
        .into_iter()
        .map(|form| match form {
            dialog_notation::Syntax::Said(form, _) => *form,
            form => form,
        })
        .find(|form| {
            form.applies() == Some("rule")
                && form.operand().is_some_and(|parts| {
                    parts.items.iter().all(|it| it.applies() != Some("deduce"))
                })
        })
        .expect("the flip");
    let core = phase::expand(&toggle)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    assert_eq!(core.when[0].form, one("(_ :grocery/toggle! {:item ?item})"));

    let send = one(r#"(:grocery/toggle! {:item item:1})"#);
    let rules: Vec<String> = phase::expand::steps(&send)
        .map_err(|(_, e)| e)?
        .iter()
        .map(|step| step.rule.clone())
        .collect();
    assert_eq!(rules, Vec::<String>::new());
    assert_eq!(
        phase::expand(&send)
            .map_err(|(_, e)| e)?
            .expect("a core form")
            .form()
            .to_string(),
        "(assert (:grocery/toggle! {:item item:1}))"
    );
    Ok(())
}

/// A receive resolves to one fact pattern in the claim's layer: its
/// subject a hole where the rule leaves it out, the variable it binds
/// where it works under the invocation.
#[dialog_common::test]
fn it_resolves_a_receive_to_one_fact_in_the_claims_layer() -> Result<()> {
    let grocery = relations(GROCERY)?;
    assert_eq!(
        resolved(
            "(induce {:when   #{(_ :grocery/toggle! {:item ?item})
                                (?item :grocery/item {:done ?done})
                                (?done boolean-not ?flipped)}
                      :assert #{(?item :grocery/done ?flipped)}})",
            &grocery
        )
        .map_err(|(_, e)| e)?,
        core_form(
            r#"(induce
                 {:when   #{(:channel claim-one
                              {:the :demo.grocery/toggle :of _ :is {:item (entity ?item) ... _}})
                            (:memory claim-one
                              {:the :demo.grocery/item :of ?item :is {:done (boolean ?done) ... _}})
                            (?done boolean-not ?flipped)}
                  :assert #{(:memory claim-one {:the :demo.grocery/done :of ?item :is ?flipped})}})"#
        )
    );
    let todo = relations(TODO)?;
    assert_eq!(
        resolved(
            "(induce {:when   #{(?task :todo/create! {:list ?list :title ?title :position ?position})
                                ({:todo ?task} entity-from ?todo)}
                      :assert #{(?todo :todo/title ?title :todo/status :todo)
                                (?list :list/item {?position ?todo})
                                (?task :command/status! :done)}})",
            &todo
        )
        .map_err(|(_, e)| e)?,
        core_form(
            r#"(induce
                 {:when   #{(:channel claim-one
                              {:the :app.todo/create :of ?task
                               :is {:list (entity ?list) :title (text ?title)
                                    :position (text ?position) ... _}})
                            ({:todo ?task} entity-from ?todo)}
                  :assert #{(:memory claim-one {:the :app.todo/title :of ?todo :is ?title})
                            (:memory claim-one {:the :app.todo/status :of ?todo :is :todo})
                            (:memory claim-one {:the {:domain :app.list.item :name ?position}
                                                :of ?list :is ?todo})
                            (:channel claim-one {:the :dialog.command/status :of ?task :is :done})}})"#
        )
    );
    Ok(())
}

/// A send in a rule's head resolves to the write and the derivation of
/// its entity: the `entity-from` formula in `:when`, the variable it
/// derives as `:of`. One sent as data resolves to the write alone, of the
/// entity that derivation gives. The primitive form prints, reads back as
/// itself, and compiles to what the written form compiles to.
#[dialog_common::test]
fn it_resolves_a_send_to_the_write_and_the_derivation_of_its_entity() -> Result<()> {
    let todo = relations(TODO)?;
    let data = r#"(:todo/create! {:list list:home :title "Buy milk" :position "a"})"#;
    let primitive = r#"(induce
         {:when   #{({:relation :app.todo/create
                       :payload {:list list:home :position "a" :title "Buy milk"}}
                     entity-from ?invocation)}
          :assert #{(:channel claim-one
                      {:the :app.todo/create :of ?invocation
                       :is {:list list:home :position "a" :title "Buy milk"}})}})"#;
    let sent = resolved(data, &todo).map_err(|(_, e)| e)?;
    assert_eq!(
        sent.to_string(),
        "(assert (:channel claim-one {:the :app.todo/create :of \
         id:AGWeNjqzicrq7JNQvBwL3vpFYrFyQWbtEohbByGZbR65 :is {:list list:home :position \"a\" \
         :title \"Buy milk\"}}))"
    );
    // It reads back as itself, and as the assert it is.
    let back = Definition::read(&sent).map_err(|(_, e)| e)?;
    assert_eq!(back.form(), sent);
    assert_eq!(
        resolved(&format!("(assert {data})"), &todo).map_err(|(_, e)| e)?,
        sent
    );
    // The primitive form, written, reads back as itself.
    let back = Definition::read(&one(primitive)).map_err(|(_, e)| e)?;
    assert_eq!(back.form(), core_form(primitive));
    let claims = claims(TODO)?;
    let written = steps(&claims, data)?;
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(written[0].starts_with("issue "), "{written:?}");
    // The premise that derives the entity, written out, sends the same.
    assert_eq!(steps(&claims, primitive)?, written);
    assert_eq!(steps(&claims, &sent.to_string())?, written);

    // In a head: the rule that sends it derives its entity when it runs.
    let head = "(induce {:when   #{(?todo :todo/tag* \"done\")}
                         :assert #{(:todo/complete! {:todo ?todo})}})";
    let primitive = r#"(induce
         {:when   #{(:memory claim-many {:the :app.todo/tag :of ?todo :is "done"})
                    ({:relation :app.todo/complete :payload {:todo ?todo}} entity-from ?invocation)}
          :assert #{(:channel claim-one
                      {:the :app.todo/complete :of ?invocation :is {:todo ?todo}})}})"#;
    assert_eq!(
        resolved(head, &todo).map_err(|(_, e)| e)?,
        core_form(primitive)
    );
    let written = steps(&claims, head)?;
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(written[0].starts_with("induce induce:1:"), "{written:?}");
    assert_eq!(steps(&claims, primitive)?, written);
    // A variable of the form's own is never taken for the entity.
    assert_eq!(
        resolved(
            "(induce {:when   #{(?invocation :todo/tag* \"done\")}
                      :assert #{(:todo/complete! {:todo ?invocation})}})",
            &todo
        )
        .map_err(|(_, e)| e)?
        .to_string(),
        "(induce {:when #{(:memory claim-many {:the :app.todo/tag :of ?invocation :is \"done\"}) \
         ({:relation :app.todo/complete :payload {:todo ?invocation}} entity-from \
         ?invocation-2)} :assert #{(:channel claim-one {:the :app.todo/complete :of \
         ?invocation-2 :is {:todo ?invocation}})}})"
    );
    Ok(())
}

/// A command written with no subject where a rule reads, in `:when` or
/// under `(unless …)`, is read as the fact of any invocation, `(_
/// :todo/complete! {:todo ?todo})`: the rule is the one written with `_`,
/// and it fires on what is sent. A fact of a relation that is no command
/// is still refused there (`tests/relations.rs`, `tests/star.rs`).
#[dialog_common::test]
async fn it_reads_a_send_where_a_rule_reads_as_any_invocation() -> Result<()> {
    let claims = claims(TODO)?;
    let relations = relations(&claims)?;
    for (bare, blank) in [
        (
            r#"(induce {:when   #{(:todo/complete! {:todo ?todo})}
                        :assert #{(?todo :todo/tag* "done")}})"#,
            r#"(induce {:when   #{(_ :todo/complete! {:todo ?todo})}
                        :assert #{(?todo :todo/tag* "done")}})"#,
        ),
        (
            r#"(induce {:when   #{(?todo :todo/title _)
                                  (unless (:todo/complete! {:todo ?todo}))}
                        :assert #{(?todo :todo/tag* "open")}})"#,
            r#"(induce {:when   #{(?todo :todo/title _)
                                  (unless (_ :todo/complete! {:todo ?todo}))}
                        :assert #{(?todo :todo/tag* "open")}})"#,
        ),
    ] {
        // The engine refuses a negated read of a record pattern, either
        // way it is written; the notation refuses neither.
        assert_eq!(
            refusals(&claims, bare)?,
            refusals(&claims, blank)?,
            "{bare}"
        );
        assert_eq!(
            resolved(bare, &relations).map_err(|(_, e)| e)?,
            resolved(blank, &relations).map_err(|(_, e)| e)?,
            "{bare}"
        );
    }

    assert!(
        refusals(
            &claims,
            r#"(induce {:when   #{(:todo/complete! {:todo ?todo})}
                        :assert #{(?todo :todo/tag* "done")}})"#
        )?
        .is_empty()
    );

    let mut notebook = Notebook::open().await?;
    notebook.submit(&accepted(true)?).await?;
    notebook
        .submit(
            r#"(induce {:when   #{(:todo/complete! {:todo ?todo})}
                            :assert #{(?todo :todo/tag* "done")}})"#,
        )
        .await?;
    let milk = "id:2nJkdMfiFegmNPemVxGsnG7hZNaWt1vW59Ljf4LsC3sV";
    notebook
        .submit(&format!("(:todo/complete! {{:todo {milk}}})"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tag* ?x))").await?,
        [format!(r#"({milk} :todo/tag* "done")"#)]
    );
    Ok(())
}

/// A send to a relation no claim declares is refused, as data and in a
/// rule's head, and nothing is written.
#[dialog_common::test]
async fn it_refuses_a_send_to_a_relation_not_declared() -> Result<()> {
    let claims = claims(TODO)?;
    for text in [
        r#"(:todo/archive! {:todo todo:1})"#,
        r#"(assert (:todo/archive {:todo todo:1}))"#,
        r#"(induce {:when   #{(?todo :todo/status :done)}
                    :assert #{(:todo/archive {:todo ?todo})}})"#,
    ] {
        let refused = refusals(&claims, text)?;
        assert!(
            matches!(refused.as_slice(), [(_, Error::Undeclared(name))]
                if name.trim_end_matches('!') == ":todo/archive"),
            "{text}: {refused:?}"
        );
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(&accepted(true)?).await?;
    let refused = notebook.submit("(:todo/archive! {:todo todo:1})").await;
    assert!(
        matches!(
            refused.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Undeclared(_)))
        ),
        "{refused:?}"
    );
    assert!(
        rows(
            &mut notebook,
            "(select ({:relation :todo/archive :payload {:todo todo:1}} entity-from ?e))"
        )
        .await
        .map(|found| found.is_empty())
        .unwrap_or(true)
    );
    Ok(())
}

/// The refusal of a send says the concept to write, under its plain name:
/// with that, and what the command carries in place of `…`, it is sent.
#[dialog_common::test]
async fn it_says_the_concept_an_undeclared_command_needs() -> Result<()> {
    let send = "(:todo/archive! {:todo todo:1})";
    let mut notebook = Notebook::open().await?;
    let refused = notebook.submit(send).await.expect_err("it is refused");
    let Some(undeclared @ Error::Undeclared(name)) = refused.downcast_ref::<Error>() else {
        panic!("{refused:?}");
    };
    assert_eq!(name, ":todo/archive!");
    let concept = "(concept :todo/archive :the domain.name/archive :as {…})";
    let said = undeclared.to_string();
    assert!(said.contains(&format!("`{concept}`")), "{said}");

    let declared = concept.replace("{…}", "{:todo entity}");
    notebook.submit(&format!("{declared}\n{send}")).await?;
    Ok(())
}

/// A command declared, sent and received: a ping, its receipt, the rule
/// that sends it, the button whose handler sends it, and the entity its
/// payload derives, asked of the engine.
const PING: &str = r#"
(concept :demo/ping :the demo.test/ping :as {:n text})
(concept :demo/heard :the demo.test/heard :as text)
(concept :demo/go :the demo.test/go :as text)
(concept :demo/button :the demo.test/button :as {:html any})
(induce {:when   #{(?task :demo/ping! {:n ?n})}
         :assert #{(?task :demo/heard* ?n)}})
(view/html (?x :demo/button ?view)
  (?x :demo/go ?n)
  (?view = [:button {:onclick (:demo/ping! {:n ?n})}]))
(concept :demo/expected :the demo.demo/expected :as any)
(rule (deduce (?x :demo/expected ?e))
  (?x :demo/go ?n)
  ({:relation :demo.test/ping :payload {:n ?n}} entity-from ?e))"#;

/// A command declared with `command`, sent as data, from a rule's head
/// and from a handler, is received as a fact of its invocation; each
/// send of the same payload is the same invocation, the entity the
/// engine derives from the relation and the payload, so a payload sent
/// twice is received once.
#[dialog_common::test]
async fn it_receives_one_invocation_from_data_a_rule_and_a_handler() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(PING).await?;
    assert!(said.is_empty(), "{said:?}");

    // As data, twice in one commit and again in another.
    notebook
        .submit(r#"(:demo/ping! {:n "a"}) (:demo/ping! {:n "a"})"#)
        .await?;
    notebook.submit(r#"(:demo/ping! {:n "a"})"#).await?;
    let heard = rows(&mut notebook, "(select (?task :demo/heard* ?n))").await?;
    let [receipt] = heard.as_slice() else {
        panic!("{heard:?}");
    };
    let invocation = receipt
        .trim_start_matches('(')
        .split_whitespace()
        .next()
        .expect("an entity")
        .to_string();

    // From a rule's head: the rule sends it once `x:1` goes, and it is
    // the invocation the data was.
    notebook
        .submit(
            r#"(induce {:when   #{(?x :demo/go ?n)}
                            :assert #{(:demo/ping! {:n ?n})}})"#,
        )
        .await?;
    notebook.submit(r#"(assert (x:1 :demo/go "a"))"#).await?;
    assert_eq!(
        rows(&mut notebook, "(select (?task :demo/heard* ?n))").await?,
        heard
    );
    // The engine derives the same entity from the relation and payload.
    assert_eq!(
        rows(&mut notebook, "(select (?x :demo/expected ?e))").await?,
        [format!("(x:1 :demo/expected {invocation})")]
    );
    // From a handler: the button drawn on a page, clicked, posts the
    // command of the same payload, which sent is the same invocation.
    let mut page = notebook
        .page(
            "(select (x:1 :demo/button {:html ?h}))",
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
    assert_eq!(sent, r#"(:demo/ping! {:n "a"})"#);
    notebook.submit(&sent).await?;
    assert_eq!(
        rows(&mut notebook, "(select (?task :demo/heard* ?n))").await?,
        heard
    );
    Ok(())
}

/// A rule that wants the invocation writes its derivation itself, and
/// writes a second fact of the same entity beside the command's: the
/// receipt and the note are of one entity, the one the send derives.
#[dialog_common::test]
async fn it_writes_a_second_fact_of_the_invocation_it_derives() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            r#"{PING}
               (concept :demo/note :the demo.test/note :as text)
               (induce {{:when   #{{(?x :demo/go ?n)
                                   ({{:relation :demo/ping! :payload {{:n ?n}}}} entity-from ?task)}}
                        :assert #{{(?task :demo/ping! {{:n ?n}}) (?task :demo/note* "sent by a rule")}}}})"#
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    notebook.submit(r#"(assert (x:1 :demo/go "b"))"#).await?;
    let expected = rows(&mut notebook, "(select (?x :demo/expected ?e))").await?;
    let [expected] = expected.as_slice() else {
        panic!("{expected:?}");
    };
    let invocation = expected
        .trim_end_matches(')')
        .split_whitespace()
        .last()
        .expect("an entity");
    assert_eq!(
        rows(&mut notebook, "(select (?task :demo/heard* ?n))").await?,
        [format!(r#"({invocation} :demo/heard* "b")"#)]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?task :demo/note* ?n))").await?,
        [format!(r#"({invocation} :demo/note* "sent by a rule")"#)]
    );
    Ok(())
}

/// A relation of any claim written with no subject, as data and in a
/// head, is the fact of the entity its relation and value derive, as a
/// command's send is (C34: subjectless writes apply to any claim, not
/// only a command's). A retract written with no subject is still
/// refused at the relation, `Error::Subjectless`, and nothing is
/// retracted.
#[dialog_common::test]
async fn it_derives_the_subject_of_a_fact_written_with_none_and_refuses_one_retracted() -> Result<()>
{
    let claims = claims(TODO)?;
    for text in [
        r#"(assert (:todo/title "x" :in :memory))"#,
        r#"(induce {:when   #{(?l :list/name "Home")}
                    :assert #{(:todo/title "x" :in :memory)}})"#,
    ] {
        let refused = refusals(&claims, text)?;
        assert!(refused.is_empty(), "{text}: {refused:?}");
    }
    let at = phase::read(&claims)?.len();
    let refused = refusals(
        &claims,
        r#"(induce {:when    #{(?l :list/name "Home")}
                    :retract #{(:todo/title "x")}})"#,
    )?;
    assert!(
        matches!(refused.as_slice(), [(path, Error::Subjectless(_))]
        if path == &vec![
            Segment::Item(at),
            Segment::Term("retract".into()),
            Segment::Value(0),
            Segment::Operator
        ]),
        "{refused:?}"
    );

    let mut notebook = Notebook::open().await?;
    notebook.submit(&accepted(true)?).await?;
    let before = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    notebook
        .submit(r#"(assert (:todo/title "Derived" :in :memory))"#)
        .await?;
    let derived = rows(
        &mut notebook,
        r#"(select {:e ?e :x ?x} (?e :todo/title ?x)
                   ({:relation :app.todo/title :payload ?x} entity-from ?e))"#,
    )
    .await?;
    assert_eq!(derived.len(), 1, "{derived:?}");
    let after = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    assert_eq!(after.len(), before.len() + 1, "{after:?}");
    let dropped = notebook
        .submit(
            r#"(induce {:when    #{(?l :list/name "Home")}
                            :retract #{(:todo/title "Derived")}})"#,
        )
        .await;
    assert!(
        matches!(
            dropped.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Subjectless(_)))
        ),
        "{dropped:?}"
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
        after
    );
    Ok(())
}

/// What tells which invocation each todo was made under: a fact kept of
/// the todo, naming the invocation it was made under, as `:todo/add`
/// derives the todo from it.
const MADE_UNDER: &str = "
(concept :todo/made-under :the app.todo/made-under :as entity)
(induce {:when   #{(?task :todo/create! {:list ?list :title ?title :position ?position})
                   ({:todo ?task} entity-from ?todo)}
         :assert #{(?todo :todo/made-under* ?task)}})";

/// The forms of the todo list the notation accepts, as one document,
/// with or without the two `:todo/create!` it sends as data. The two
/// queries of pages name `:site/param`, which nothing declares, and
/// `:list/remaining` counts rows (`tests/relations.rs`).
fn accepted(sends: bool) -> Result<String> {
    let parsed = dialog_notation::parse_document(TODO);
    let analyzer = Analyzer::new()?;
    let checked = dialog_notation::compiler::check_forms(&analyzer, TODO);
    let lines: Vec<&str> = TODO.lines().collect();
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
        let text = lines[span.start.line as usize..=span.end.line as usize].join("\n");
        if !sends && text.starts_with("(assert (:todo/create!") {
            continue;
        }
        kept.push_str(&text);
        kept.push('\n');
    }
    Ok(kept)
}

/// The invocation of `:todo/create!` with the members `payload`, and the
/// todo made under it, each as `entity-from` derives it when asked.
async fn derived(notebook: &mut Notebook, payload: &str) -> Result<(String, String)> {
    let found = rows(
        notebook,
        &format!(
            "(select [?todo ?task] (?todo :todo/made-under* ?task)
               ({{:relation :app.todo/create :payload {{{payload}}}}} entity-from ?task)
               ({{:todo ?task}} entity-from ?todo))"
        ),
    )
    .await?;
    let [row] = found.as_slice() else {
        anyhow::bail!("{payload}: {found:?}");
    };
    let parts: Vec<&str> = row.trim_matches(['[', ']']).split_whitespace().collect();
    Ok((parts[1].to_string(), parts[0].to_string()))
}

/// The todo list end to end: its data asserted, two `:todo/create!` with
/// different payloads sent in one commit give two todos, uncrossed, each
/// made under its own invocation; `:todo/complete!` and `:todo/rename!`
/// take effect; and the same command with the same payload sent again,
/// twice in one commit, in a later commit, or from a rule's head, is the
/// same invocation and makes nothing new.
#[dialog_common::test]
async fn it_runs_the_todo_list_each_todo_under_its_own_invocation() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!("{}\n{MADE_UNDER}", accepted(false)?))
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/name ?n))").await?,
        [r#"(list:home :list/name "Home")"#]
    );
    assert!(
        rows(&mut notebook, "(select (?t :todo/title ?x))")
            .await?
            .is_empty()
    );

    notebook
        .submit(
            r#"(:todo/create! {:list list:home :title "Buy milk" :position "a"})
               (:todo/create! {:list list:home :title "Call the plumber" :position "b"})"#,
        )
        .await?;
    let (milk_task, milk) = derived(
        &mut notebook,
        r#":list list:home :title "Buy milk" :position "a""#,
    )
    .await?;
    let (plumber_task, plumber) = derived(
        &mut notebook,
        r#":list list:home :title "Call the plumber" :position "b""#,
    )
    .await?;
    assert_ne!(milk_task, plumber_task);
    assert_ne!(milk, plumber);
    // The same todos `tests/forms.rs` runs the fixture's own data to.
    assert_eq!(milk, "id:2nJkdMfiFegmNPemVxGsnG7hZNaWt1vW59Ljf4LsC3sV");
    assert_eq!(plumber, "id:FGR5X2jSnCkobRto7DSwK1Xos8cFndG35iR1sLjnSz6R");
    let mut made = rows(&mut notebook, "(select (?t :todo/made-under* ?task))").await?;
    made.sort();
    let mut expected = vec![
        format!("({milk} :todo/made-under* {milk_task})"),
        format!("({plumber} :todo/made-under* {plumber_task})"),
    ];
    expected.sort();
    assert_eq!(made, expected);
    // Uncrossed: each todo has its own title, and sits at its own
    // position.
    let mut titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    titles.sort();
    let mut expected = vec![
        format!(r#"({milk} :todo/title "Buy milk")"#),
        format!(r#"({plumber} :todo/title "Call the plumber")"#),
    ];
    expected.sort();
    assert_eq!(titles, expected);
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/item {?p ?t}))").await?,
        [
            format!(r#"(list:home :list/item {{"a" {milk}}})"#),
            format!(r#"(list:home :list/item {{"b" {plumber}}})"#),
        ]
    );

    // Completing the milk marks it done, and nothing else.
    notebook
        .submit(&format!("(:todo/complete! {{:todo {milk}}})"))
        .await?;
    let mut statuses = rows(&mut notebook, "(select (?t :todo/status ?s))").await?;
    statuses.sort();
    let mut expected = vec![
        format!("({milk} :todo/status :done)"),
        format!("({plumber} :todo/status :todo)"),
    ];
    expected.sort();
    assert_eq!(statuses, expected);
    // Renaming the plumber retitles it, and nothing else.
    notebook
        .submit(&format!(
            r#"(:todo/rename! {{:todo {plumber} :title "Call Mario"}})"#
        ))
        .await?;
    let mut titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    titles.sort();
    let mut expected = vec![
        format!(r#"({milk} :todo/title "Buy milk")"#),
        format!(r#"({plumber} :todo/title "Call Mario")"#),
    ];
    expected.sort();
    assert_eq!(titles, expected);

    // The same command with the same payload, sent twice in one commit,
    // its members in another order the second time, is one invocation:
    // one todo, made under it.
    notebook
        .submit(
            r#"(:todo/create! {:list list:home :title "Water plants" :position "c"})
               (:todo/create! {:position "c" :title "Water plants" :list list:home})"#,
        )
        .await?;
    let (water_task, water) = derived(
        &mut notebook,
        r#":list list:home :title "Water plants" :position "c""#,
    )
    .await?;
    let titled = |rows: &[String], title: &str| {
        rows.iter()
            .filter(|row| row.ends_with(&format!(r#":todo/title "{title}")"#)))
            .count()
    };
    assert_eq!(
        titled(
            &rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
            "Water plants"
        ),
        1
    );
    // Sent again in a later commit, and from a rule's head, it is the
    // same invocation, worked out by the rule when it runs: still the
    // one todo, made under the one invocation. The rule that sends
    // another payload beside it makes the one new todo, so the rules
    // ran.
    notebook
        .submit(
            r#"(:todo/create! {:list list:home :title "Water plants" :position "c"})
               (concept :list/watered :the app.list/watered :as boolean)
               (induce {:when   #{(?l :list/watered true)}
                        :assert #{(:todo/create! {:list ?l :title "Water plants" :position "c"})}})
               (induce {:when   #{(?l :list/watered true)}
                        :assert #{(:todo/create! {:list ?l :title "Feed the cat" :position "d"})}})"#,
        )
        .await?;
    notebook
        .submit("(assert (list:home :list/watered true))")
        .await?;
    let titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    assert_eq!(titled(&titles, "Water plants"), 1, "{titles:?}");
    assert_eq!(titled(&titles, "Feed the cat"), 1, "{titles:?}");
    assert_eq!(titles.len(), 4, "{titles:?}");
    assert_eq!(
        rows(
            &mut notebook,
            &format!("(select ({water} :todo/made-under* ?task))")
        )
        .await?,
        [format!("({water} :todo/made-under* {water_task})")]
    );
    // The cat's todo is made under the invocation its payload derives.
    derived(
        &mut notebook,
        r#":list list:home :title "Feed the cat" :position "d""#,
    )
    .await?;
    Ok(())
}

/// Nothing depends on the order commands are claimed in: a document
/// written after everything else, its rule before the claim of the
/// command it reads, and the command sent after it, works. No rule
/// ranges over the commands known when it was compiled.
#[dialog_common::test]
async fn it_runs_a_command_claimed_after_everything_else() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(&accepted(true)?).await?;
    let milk = "id:2nJkdMfiFegmNPemVxGsnG7hZNaWt1vW59Ljf4LsC3sV";
    notebook
        .submit(
            r#"; Flag a todo urgent.
               (rule (_ :todo/flag! {:todo ?todo})
                 @name :todo/flag
                 (assert (?todo :todo/tag* "urgent")))

               (concept :todo/flag :the app.todo/flag :as {:todo entity})"#,
        )
        .await?;
    notebook
        .submit(&format!("(:todo/flag! {{:todo {milk}}})"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tag* ?x))").await?,
        [format!(r#"({milk} :todo/tag* "urgent")"#)]
    );
    Ok(())
}

/// Bob's toggle: two items, the toggle sent for one flips it and leaves
/// the other; sent again, it flips back.
#[dialog_common::test]
async fn it_toggles_one_grocery_item_of_two() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/done false))
               (assert (item:2 :grocery/name "eggs" :grocery/done false))"#,
        )
        .await?;
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/item {:name ?n :done ?d}))"
        )
        .await?,
        [
            r#"(item:1 :grocery/item {:done true :name "milk"})"#,
            r#"(item:2 :grocery/item {:done false :name "eggs"})"#,
        ]
    );
    notebook.submit("(:grocery/toggle! {:item item:1})").await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/item {:name ?n :done ?d}))"
        )
        .await?,
        [
            r#"(item:1 :grocery/item {:done false :name "milk"})"#,
            r#"(item:2 :grocery/item {:done false :name "eggs"})"#,
        ]
    );
    Ok(())
}

/// A keyword key is kept as written in every phase, and where it holds a
/// `/` or a `.`, which the name of an attribute cannot, it is refused
/// where it is compiled: nothing rewrites it into another name.
#[dialog_common::test]
fn it_refuses_a_keyword_key_no_attribute_can_be_named() -> Result<()> {
    let claims = "(concept :doc/index :the demo.doc.index :as {keyword any})";
    let refused = refusals(claims, "(assert (doc:1 :doc/index* {:todo/create 1}))")?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))] if message.contains(":todo/create")),
        "{refused:?}"
    );
    let refused = refusals(
        claims,
        "(induce {:when   #{({:todo/create ?e} entity-from ?e)}
                  :assert #{(doc:1 :doc/index* {:todo ?e})}})",
    )?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))] if message.contains(":todo/create")),
        "{refused:?}"
    );
    assert!(refusals(claims, "(assert (doc:1 :doc/index* {:todo 1}))")?.is_empty());
    Ok(())
}

/// The claims of a note posted with members named as the derivation's
/// own words, the result's and the subject's, and of what a rule says it
/// heard.
const POST: &str = r#"(concept :note/post :the demo.note/post
                        :as {:the text :relation text :payload text :is text :of text})
                      (concept :note/heard :the demo.note/heard :as text)
                      (induce {:when   #{(_ :note/post! {:the ?the :relation ?relation :payload ?payload :is ?is
                                                      :of ?of})}
                               :assert #{(note:1 :note/heard* ?is)}})"#;

/// The entity of an invocation is derived from `{:relation <attribute>
/// :payload <value>}`, the payload nested whole, so no member name is
/// the derivation's: a payload may name `:the`, `:relation`, `:payload`,
/// `:is` and `:of`. The send resolves to the derivation of its whole
/// payload, and is delivered: the rule receiving it reads each member.
#[dialog_common::test]
async fn it_derives_an_invocation_from_a_payload_whatever_its_members_are_named() -> Result<()> {
    let send = r#"(:note/post! {:the "a" :relation "b" :payload "c" :is "d" :of "e"})"#;
    let claims = claims(POST)?;
    let derivation = r#"(induce
         {:when   #{({:relation :demo.note/post
                      :payload  {:is "d" :of "e" :payload "c" :relation "b" :the "a"}}
                     entity-from ?invocation)}
          :assert #{(:channel claim-one
                      {:the :demo.note/post :of ?invocation
                       :is {:is "d" :of "e" :payload "c" :relation "b" :the "a"}})}})"#;
    assert_eq!(steps(&claims, send)?, steps(&claims, derivation)?);
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(POST).await?;
    assert!(said.is_empty(), "{said:?}");
    let (_, said) = notebook.submit(send).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?n :note/heard* ?x))").await?,
        [r#"(note:1 :note/heard* "d")"#]
    );
    Ok(())
}

/// A send whose payload is one variable, bound whole to a record: its
/// entity is derived from that record, the same entity the send written
/// member by member derives, and it is delivered as that send is.
#[dialog_common::test]
async fn it_sends_a_payload_bound_whole() -> Result<()> {
    let requests = r#"(concept :grocery/request :the demo.grocery/request
                        :as {:item entity})
                      (concept :grocery/sent :the demo.grocery/sent :as boolean)
                      ; A request toggles its item, once: its payload is sent
                      ; whole.
                      (rule (?request :grocery/request* ?payload)
                        @name :grocery/requested
                        (unless (?request :grocery/sent true))
                        (assert (?request :grocery/sent true))
                        (assert (:grocery/toggle! ?payload)))"#;
    let relations = relations(&format!("{GROCERY}\n{requests}"))?;
    assert_eq!(
        resolved(
            "(induce {:when   #{(?request :grocery/request* ?payload)}
                      :assert #{(:grocery/toggle! ?payload)}})",
            &relations
        )
        .map_err(|(_, e)| e)?
        .to_string()
        .replace("?invocation[0]", "?invocation"),
        core_form(
            r#"(induce
                 {:when   #{(:memory claim-many {:the :demo.grocery/request :of ?request :is ({:item entity} ?payload)})
                            ({:relation :demo.grocery/toggle :payload ?payload}
                             entity-from ?invocation)}
                  :assert #{(:channel claim-one
                              {:the :demo.grocery/toggle :of ?invocation :is ?payload})}})"#
        )
        .to_string()
    );
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{GROCERY}\n{requests}")).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(
            r#"(assert (item:1 :grocery/name "milk" :grocery/done false))
               (assert (item:2 :grocery/name "eggs" :grocery/done false))"#,
        )
        .await?;
    notebook
        .submit("(assert (request:1 :grocery/request* {:item item:1}))")
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?i :grocery/done ?d))").await?,
        [
            "(item:1 :grocery/done true)",
            "(item:2 :grocery/done false)",
        ]
    );
    // The invocation is the one the send written member by member is: a
    // record is one value however it is spelled. A request holds several
    // payloads, so the concepts of their invocations are starred.
    notebook
        .submit(
            "(concept :grocery/whole :the demo.grocery/whole :as any) (rule (deduce (?r :grocery/whole* ?e))
               (?r :grocery/request* ?p)
               ({:relation :demo.grocery/toggle :payload ?p} entity-from ?e))
             (concept :grocery/written :the demo.grocery/written :as any)
             (rule (deduce (?r :grocery/written* ?e))
               (?r :grocery/request* _)
               ({:relation :demo.grocery/toggle :payload {:item item:1}} entity-from ?e))",
        )
        .await?;
    let whole = rows(&mut notebook, "(select (?r :grocery/whole* ?e))").await?;
    let written = rows(&mut notebook, "(select (?r :grocery/written* ?e))").await?;
    assert_eq!(whole.len(), 1, "{whole:?}");
    assert_eq!(
        whole[0].replace(":grocery/whole*", ":grocery/written*"),
        written[0]
    );
    Ok(())
}

/// What a todo is planned with: a command that may carry a due date, the
/// rule that sends it, from a plan, with the todo's due date where it has
/// one, the rule that receives it under its invocation, and the two
/// invocations a todo's schedule may be, with and without a due date.
const SCHEDULE: &str = r#"
(concept :todo/plan :the app.todo/plan :as {:todo entity})
(concept :todo/schedule :the app.todo/schedule
  :as {:todo entity :due (option text)})
(concept :todo/scheduled :the app.todo/scheduled :as entity)
(rule (_ :todo/plan! {:todo ?todo})
  @name :todo/schedule
  (?todo :todo/due (option ?due))
  (assert (:todo/schedule! {:todo ?todo :due (option ?due)})))
(induce {:when   #{(?task :todo/schedule! {:todo ?todo})}
         :assert #{(?todo :todo/scheduled* ?task)}})
(concept :todo/dated-schedule :the app.todo/dated-schedule :as any)
(rule (deduce (?todo :todo/dated-schedule ?task))
  (?todo :todo/title _)
  ({:relation :app.todo/schedule :payload {:todo ?todo :due "monday"}} entity-from ?task))
(concept :todo/undated-schedule :the app.todo/undated-schedule :as any)
(rule (deduce (?todo :todo/undated-schedule ?task))
  (?todo :todo/title _)
  ({:relation :app.todo/schedule :payload {:todo ?todo}} entity-from ?task))"#;

/// The last word of the row of `found` about `todo`: what it says of it.
fn said_of(found: &[String], todo: &str) -> String {
    found
        .iter()
        .find(|row| row.contains(todo))
        .and_then(|row| row.trim_end_matches(')').split_whitespace().last())
        .map(str::to_string)
        .unwrap_or_default()
}

/// A send with a member that may be missing, `(option ?due)`: where the
/// todo has a due date the payload holds it, and where it has none the
/// member is left out of the payload, so the invocation is the one the
/// send written without it derives. Each is delivered.
#[dialog_common::test]
async fn it_sends_a_member_that_may_be_missing() -> Result<()> {
    let relations = relations(&format!("{}\n{SCHEDULE}", claims(TODO)?))?;
    assert_eq!(
        resolved(
            "(induce {:when   #{(_ :todo/plan! {:todo ?todo})
                                (?todo :todo/due (option ?due))}
                      :assert #{(:todo/schedule! {:todo ?todo :due (option ?due)})}})",
            &relations
        )
        .map_err(|(_, e)| e)?
        .to_string()
        .replace("?invocation[0]", "?invocation"),
        core_form(
            r#"(induce
                 {:when   #{(:channel claim-one
                              {:the :app.todo/plan :of _ :is {:todo (entity ?todo) ... _}})
                            (:memory claim-one {:the :app.todo/due :of ?todo :is (option (text ?due))})
                            ({:relation :app.todo/schedule
                              :payload  {:due (option (text ?due)) :todo ?todo}}
                             entity-from ?invocation)}
                  :assert #{(:channel claim-one
                              {:the :app.todo/schedule :of ?invocation
                               :is {:due (option (text ?due)) :todo ?todo}})}})"#
        )
        .to_string()
    );
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!("{}\n{SCHEDULE}", accepted(true)?))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let (milk, plumber) = (
        "id:2nJkdMfiFegmNPemVxGsnG7hZNaWt1vW59Ljf4LsC3sV",
        "id:FGR5X2jSnCkobRto7DSwK1Xos8cFndG35iR1sLjnSz6R",
    );
    notebook
        .submit(&format!(r#"(assert ({milk} :todo/due "monday"))"#))
        .await?;
    notebook
        .submit(&format!(
            "(:todo/plan! {{:todo {milk}}}) (:todo/plan! {{:todo {plumber}}})"
        ))
        .await?;
    let dated = rows(&mut notebook, "(select (?t :todo/dated-schedule ?task))").await?;
    let undated = rows(&mut notebook, "(select (?t :todo/undated-schedule ?task))").await?;
    let mut scheduled = rows(&mut notebook, "(select (?t :todo/scheduled* ?task))").await?;
    scheduled.sort();
    let mut expected = vec![
        format!("({milk} :todo/scheduled* {})", said_of(&dated, milk)),
        format!(
            "({plumber} :todo/scheduled* {})",
            said_of(&undated, plumber)
        ),
    ];
    expected.sort();
    assert_eq!(scheduled, expected);
    assert_ne!(said_of(&dated, milk), said_of(&undated, milk));
    Ok(())
}

/// A command is a claim in the channel of one value a subject: two sends
/// of one command with different payloads in one turn are two
/// invocations, each its own entity derived from the relation and its
/// payload, and a rule reading the command receives both; two identical
/// sends are one invocation. A send under a subject written out is a
/// relation of one value a subject as any unstarred one: two payloads of one
/// subject in one document are refused.
#[dialog_common::test]
async fn it_receives_each_send_of_a_turn_under_its_own_invocation() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(PING).await?;
    assert!(said.is_empty(), "{said:?}");

    notebook
        .submit(r#"(:demo/ping! {:n "a"}) (:demo/ping! {:n "b"})"#)
        .await?;
    let mut heard = rows(&mut notebook, "(select (?task :demo/heard* ?n))").await?;
    heard.sort_by_key(|row| row.rsplit(' ').next().map(str::to_string));
    let invocations: std::collections::BTreeSet<String> = heard
        .iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect();
    assert_eq!(heard.len(), 2, "{heard:?}");
    assert_eq!(invocations.len(), 2, "two invocations: {heard:?}");
    assert!(
        heard[0].ends_with(r#":demo/heard* "a")"#) && heard[1].ends_with(r#":demo/heard* "b")"#),
        "{heard:?}"
    );

    notebook
        .submit(r#"(:demo/ping! {:n "c"}) (:demo/ping! {:n "c"})"#)
        .await?;
    let heard = rows(&mut notebook, r#"(select (?task :demo/heard* "c"))"#).await?;
    assert_eq!(heard.len(), 1, "two identical sends are one: {heard:?}");

    let two = r#"(assert (task:1 :demo/ping! {:n "x"})) (assert (task:1 :demo/ping! {:n "y"}))"#;
    let refused = notebook.submit(two).await.expect_err("two of one subject");
    assert!(
        matches!(refused.downcast_ref::<Error>(), Some(Error::TwoWritten(of, ..)) if of == ":demo/ping!"),
        "{refused:?}"
    );
    let read = "(select (task:1 :demo/heard* ?n))";
    assert!(rows(&mut notebook, read).await?.is_empty());
    let said = format!("{refused:#}");
    assert!(
        said.contains("write :demo/ping*! in both, and in the rules that hear it, to keep both"),
        "{said}"
    );
    Ok(())
}

/// A view's handler posts only a claim in the channel, by its `!` name:
/// a bare post, `(:demo/save {…})`, is no command a page sends (a command
/// declared without `!` was posted so before C1, the port trap). It is
/// refused at the check, naming the `!` send, and nothing of the document
/// is kept. A claim said no layer (it was also tried `:in :memory`, which
/// a claim no longer says, decision A' of 2026-12-20).
#[dialog_common::test]
async fn it_refuses_a_handler_posting_a_command_kept_outside_the_channel() -> Result<()> {
    for save in ["(concept :demo/save :the demo.test/save :as {:n text})"] {
        let claims = format!(
            r#"{save}
               (concept :demo/go :the demo.test/go :as text)
               (concept :demo/button :the demo.test/button :as {{:html any}})"#
        );
        let view = r#"(view/html (?x :demo/button ?view)
                        (?x :demo/go ?n)
                        (?view = [:button {:onclick (:demo/save {:n ?n})}]))"#;
        let refused = refusals(&claims, view)?;
        assert!(
            matches!(refused.as_slice(), [(_, Error::Refused(why))]
                if why.contains("posts demo/save,") && why.contains("(:demo/save! {…})")),
            "{save}: {refused:?}"
        );
        let mut notebook = Notebook::open().await?;
        let submitted = notebook.submit(&format!("{claims}\n{view}")).await;
        assert!(
            matches!(
                submitted.as_ref().map_err(|e| e.downcast_ref::<Error>()),
                Err(Some(Error::Refused(_)))
            ),
            "{save}: {submitted:?}"
        );
        notebook.submit(&claims).await?;
        notebook.submit(r#"(assert (x:1 :demo/go "a"))"#).await?;
        assert!(
            rows(&mut notebook, "(select (?x :demo/button {:html ?h}))")
                .await
                .map(|found| found.is_empty())
                .unwrap_or(true),
            "{save}: nothing of the view is kept"
        );
    }
    Ok(())
}

/// A command written by its bare name is the claim in the layer the
/// fact names: a rule writes it `:in :memory`, and it reads back there;
/// the `!` read of the channel does not see it.
#[dialog_common::test]
async fn it_writes_a_commands_relation_into_memory_by_its_bare_name() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :mail/relay :the demo.mail/relay :as {:to text})
             (concept :mail/to :the demo.mail/to :as text)
             (concept :mail/heard :the demo.mail/heard :as text)
             (induce {:when   #{(?i :mail/to ?t)}
                      :assert #{(?i :mail/relay {:to ?t} :in :memory)}})
             (induce {:when   #{(?i :mail/relay! {:to ?t})}
                      :assert #{(?i :mail/heard* ?t)}})",
        )
        .await?;
    notebook.submit(r#"(assert (x:1 :mail/to "ada"))"#).await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :mail/relay {:to ?t} :in :memory))"
        )
        .await?,
        [r#"(x:1 :mail/relay {:to "ada"})"#]
    );
    assert!(
        rows(&mut notebook, "(select (?i :mail/heard* ?t))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// A fact or a premise written with no subject is of any claim, not
/// only a command's: `(assert (:note/text "x" :in :memory))` writes the fact of the
/// entity its relation and its value derive, as a send's is, and read,
/// `(:note/text ?t)` reads it of any subject, `(_ :note/text ?t)`.
#[dialog_common::test]
async fn it_writes_and_reads_any_claim_with_no_subject() -> Result<()> {
    let claims = r#"(concept :note/text :the demo.note/text :as text)
                    (concept :note/card :the demo.note/card :as {:title text})
                    (concept :note/seen :the demo.note/seen :as text)
                    (concept :note/derived :the demo.note/derived :as any)
                    (rule (deduce (?e :note/derived ?d))
                      (?e :note/text ?t)
                      ({:relation :demo.note/text :payload ?t} entity-from ?d))"#;
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(claims).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit(r#"(assert (:note/text "x" :in :memory)) (assert (:note/card {:title "a"} :in :memory))"#)
        .await?;
    let derived = rows(&mut notebook, "(select (?e :note/derived ?d))").await?;
    let [row] = derived.as_slice() else {
        panic!("{derived:?}");
    };
    let mut parts = row
        .trim_start_matches('(')
        .trim_end_matches(')')
        .split_whitespace();
    let (subject, invocation) = (parts.next(), parts.last());
    assert_eq!(subject, invocation, "the subject is the one derived: {row}");
    assert_eq!(
        rows(
            &mut notebook,
            "(select {:e ?e :d ?d} (?e :note/derived ?d) (:note/card {:title ?c}))"
        )
        .await?
        .len(),
        1
    );
    notebook
        .submit(
            r#"(induce {:when   #{(:note/card {:title ?t}) (unless (s:1 :note/seen* ?t))}
                            :assert #{(s:1 :note/seen* ?t)}})"#,
        )
        .await?;
    notebook
        .submit(r#"(assert (:note/card {:title "b"} :in :memory))"#)
        .await?;
    let mut seen = rows(&mut notebook, "(select (s:1 :note/seen* ?t))").await?;
    seen.sort();
    assert_eq!(
        seen,
        [r#"(s:1 :note/seen* "a")"#, r#"(s:1 :note/seen* "b")"#]
    );
    Ok(())
}

/// A `deduce` whose head has no subject concludes the fact of the
/// entity its relation and its value derive, one subject a value: its
/// value is never one of several of a subject, so a value a formula
/// computes, `(?t text-upper-case ?u)`, or a premise reads of any
/// subject, `(?e :n/text ?t)`, is accepted as a constant is, and each
/// value read is concluded once. It was refused as a value a subject
/// has several of.
#[dialog_common::test]
async fn it_deduces_a_fact_with_no_subject_of_whatever_value_its_premises_bind() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :n/text :the demo.n/text :as text)
               (concept :n/up :the demo.n/up :as text)
               (concept :n/copy :the demo.n/copy :as text)
               (assert (n:1 :n/text "a"))
               (assert (n:2 :n/text "b"))"#,
        )
        .await?;
    for (rule, select, values) in [
        (
            "(deduce {:when #{(?e :n/text ?t) (?t text-upper-case ?u)} :assert #{(:n/up ?u)}})",
            "(select (?e :n/up ?u))",
            [r#":n/up "A""#, r#":n/up "B""#],
        ),
        (
            "(deduce {:when #{(?e :n/text ?t)} :assert #{(:n/copy ?t)}})",
            "(select (?e :n/copy ?u))",
            [r#":n/copy "a""#, r#":n/copy "b""#],
        ),
    ] {
        let (_, said) = notebook.submit(rule).await?;
        assert!(said.is_empty(), "{rule}: {said:?}");
        let found = rows(&mut notebook, select).await?;
        assert_eq!(found.len(), 2, "{rule}: {found:?}");
        for value in values {
            assert!(
                found.iter().any(|row| row.contains(value)),
                "{rule}: {found:?}"
            );
        }
    }
    Ok(())
}

/// A handler posts a command into the default channel; an inductive rule
/// receives it, binding its invocation, and asserts a fact into a named
/// channel, `:in channel:outbox`. Another rule reads that fact in the
/// named channel during the tick and keeps what it saw in memory; rules
/// reading it in the default channel and in memory see nothing. After the
/// tick the fact is in no layer: a channel holds a fact for its tick only.
#[dialog_common::test]
async fn it_routes_a_received_command_into_a_named_channel_for_its_tick() -> Result<()> {
    const MAIL: &str = r#"(concept :mail/send :the demo.mail/send :as {:to text})
(concept :mail/out :the demo.mail/out :as {:to text})
(concept :mail/seen :the demo.mail/seen :as text)
(concept :mail/defaulted :the demo.mail/defaulted :as text)
(concept :mail/kept :the demo.mail/kept :as text)
(concept :mail/page :the demo.mail/page :as {:html any})
(concept :mail/to :the demo.mail/to :as text)"#;
    const ROUTES: &str = r#"(induce {:when   #{(?i :mail/send! {:to ?t})}
                                     :assert #{(?i :mail/out {:to ?t} :in channel:outbox)}})
(induce {:when   #{(?i :mail/out {:to ?t} :in channel:outbox)}
         :assert #{(?i :mail/seen* ?t)}})
(induce {:when   #{(?i :mail/out {:to ?t} :in :channel)}
         :assert #{(?i :mail/defaulted* ?t)}})
(induce {:when   #{(?i :mail/out {:to ?t} :in :memory)}
         :assert #{(?i :mail/kept* ?t)}})"#;
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            "{MAIL}\n(view/html (?x :mail/page [:button {{:onclick (:mail/send! {{:to ?t}})}} \
             \"go\"]) (?x :mail/to ?t))\n(assert (x:1 :mail/to \"ada\"))"
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    stack.channel(&"channel:outbox".parse()?)?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = |analyzer: &Analyzer, text: &str| {
        let checked = check(analyzer, text);
        let refused: Vec<String> = checked
            .refusals()
            .map(|said| said.message.clone())
            .collect();
        assert!(refused.is_empty(), "{text}: {refused:?}");
        checked
    };
    let routes = checked(&analyzer, &format!("{MAIL}\n{ROUTES}"));
    let (transaction, _) =
        dialog_notation::stage(stack.transaction(), &analyzer, &routes, &notebook.operator).await?;
    transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    analyzer.applied(&routes);

    let mut page = notebook
        .page(
            "(select (x:1 :mail/page {:html ?h}))",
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
    assert_eq!(sent, r#"(:mail/send! {:to "ada"})"#);
    let post = checked(&analyzer, &sent);
    let (transaction, _) =
        dialog_notation::stage(stack.transaction(), &analyzer, &post, &notebook.operator).await?;
    let report = transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    assert!(
        report
            .commands()
            .iter()
            .any(|command| command.the.to_string() == "demo.mail/send"),
        "{:?}",
        report.commands()
    );

    let mut rows = Vec::new();
    for read in [
        "(select (?i :mail/seen* ?t))",
        "(select (?i :mail/defaulted* ?t))",
        "(select (?i :mail/kept* ?t))",
        "(select (?i :mail/out {:to ?t} :in channel:outbox))",
        "(select (?i :mail/out {:to ?t} :in :channel))",
        "(select (?i :mail/out {:to ?t} :in :memory))",
        "(select (?i :mail/out {:to ?t}))",
    ] {
        let read = checked(&analyzer, read);
        let answers = dialog_notation::answer(&stack, &read, &notebook.operator).await;
        let mut found = Vec::new();
        for form in answers.forms {
            found.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.push(found);
    }
    let [seen, defaulted, kept, after @ ..] = rows.as_slice() else {
        unreachable!("seven reads");
    };
    assert!(
        matches!(seen.as_slice(), [row] if row.ends_with(r#":mail/seen* "ada")"#)),
        "{seen:?}"
    );
    assert!(defaulted.is_empty(), "{defaulted:?}");
    assert!(kept.is_empty(), "{kept:?}");
    assert!(after.iter().all(Vec::is_empty), "{after:?}");
    Ok(())
}

/// The command contract of 2026-12-14: "an inductive rule's assert may
/// say `:in channel:outbox`". A rule receiving a posted command asserts
/// an invocation of another command into the named channel, and a rule
/// reading that command in the named channel during the tick sees it and
/// keeps what it saw in memory; read in the default channel it is not
/// there. A command is a claim like any other, kept in the layer a fact
/// names: `!` is the channel, and a `!` fact naming another layer, `:in
/// :memory`, `:in session:x` or a variable, is refused, `Error::Sent`;
/// a handler's send still names no layer.
#[dialog_common::test]
async fn it_routes_an_assert_of_a_command_into_a_named_channel() -> Result<()> {
    const MAIL: &str = r#"(concept :mail/send :the demo.mail/send :as {:to text})
(concept :mail/relay :the demo.mail/relay :as {:to text})
(concept :mail/relayed :the demo.mail/relayed :as text)
(concept :mail/defaulted :the demo.mail/defaulted :as text)
(concept :mail/page :the demo.mail/page :as {:html any})
(concept :mail/to :the demo.mail/to :as text)"#;
    const ROUTES: &str = r#"(induce {:when   #{(?i :mail/send! {:to ?t})}
                                     :assert #{(?i :mail/relay {:to ?t} :in channel:outbox)}})
(induce {:when   #{(?i :mail/relay {:to ?t} :in channel:outbox)}
         :assert #{(?i :mail/relayed* ?t)}})
(induce {:when   #{(?i :mail/relay {:to ?t} :in :channel)}
         :assert #{(?i :mail/defaulted* ?t)}})"#;
    for refused in [
        "(induce {:when   #{(?i :mail/send! {:to ?t})}
                  :assert #{(?i :mail/relay! {:to ?t} :in :memory)}})",
        "(induce {:when   #{(?i :mail/send! {:to ?t})}
                  :assert #{(?i :mail/relay! {:to ?t} :in session:x)}})",
        "(induce {:when   #{(?i :mail/send! {:to ?t})
                            (?i :mail/send {:to ?t} :in ?l)}
                  :assert #{(?i :mail/relay! {:to ?t} :in ?l)}})",
    ] {
        let analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &format!("{MAIL}\n{refused}"));
        let errors: Vec<Error> = checked
            .refusals()
            .filter_map(|said| said.refusal.clone())
            .collect();
        assert!(
            matches!(errors.as_slice(), [Error::Sent(_)]),
            "{refused}: {errors:?}"
        );
    }
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            "{MAIL}\n(view/html (?x :mail/page [:button {{:onclick (:mail/send! {{:to ?t}})}} \
             \"go\"]) (?x :mail/to ?t))\n(assert (x:1 :mail/to \"ada\"))"
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    stack.channel(&"channel:outbox".parse()?)?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = |analyzer: &Analyzer, text: &str| {
        let checked = check(analyzer, text);
        let refused: Vec<String> = checked
            .refusals()
            .map(|said| said.message.clone())
            .collect();
        assert!(refused.is_empty(), "{text}: {refused:?}");
        checked
    };
    let routes = checked(&analyzer, &format!("{MAIL}\n{ROUTES}"));
    let (transaction, _) =
        dialog_notation::stage(stack.transaction(), &analyzer, &routes, &notebook.operator).await?;
    transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;
    analyzer.applied(&routes);

    let post = checked(&analyzer, r#"(:mail/send! {:to "ada"})"#);
    let (transaction, _) =
        dialog_notation::stage(stack.transaction(), &analyzer, &post, &notebook.operator).await?;
    transaction
        .commit()
        .publish()
        .perform(&notebook.operator)
        .await?;

    let mut rows = Vec::new();
    for read in [
        "(select (?i :mail/relayed* ?t))",
        "(select (?i :mail/defaulted* ?t))",
    ] {
        let read = checked(&analyzer, read);
        let answers = dialog_notation::answer(&stack, &read, &notebook.operator).await;
        let mut found = Vec::new();
        for form in answers.forms {
            found.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.push(found);
    }
    let [relayed, defaulted] = rows.as_slice() else {
        unreachable!("two reads");
    };
    assert!(
        matches!(relayed.as_slice(), [row] if row.ends_with(r#":mail/relayed* "ada")"#)),
        "{relayed:?}"
    );
    assert!(defaulted.is_empty(), "{defaulted:?}");
    Ok(())
}

/// The mail claims the named-channel tests below share.
const OUTBOX: &str = r#"(concept :mail/send :the demo.mail/send :as {:to text})
(concept :mail/relay :the demo.mail/relay :as {:to text})
(concept :mail/got :the demo.mail/got :as text)
(concept :mail/relayed :the demo.mail/relayed :as text)
(concept :mail/kept :the demo.mail/kept :as text)
(concept :mail/log :the demo.mail/log :as text)
(concept :mail/page :the demo.mail/page :as {:html any})
(concept :mail/to :the demo.mail/to :as text)"#;

/// After [`OUTBOX`], `routes` staged on a branch, then `(:mail/send! {:to
/// "ada"})` posted, the rows of each of `reads`.
async fn routed(routes: &str, reads: &[&str]) -> Result<Vec<Vec<String>>> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            "{OUTBOX}\n(view/html (?x :mail/page [:button {{:onclick (:mail/send! {{:to ?t}})}} \
             \"go\"]) (?x :mail/to ?t))\n(assert (x:1 :mail/to \"ada\"))"
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    stack.channel(&"channel:outbox".parse()?)?;
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = |analyzer: &Analyzer, text: &str| {
        let checked = check(analyzer, text);
        let refused: Vec<String> = checked
            .refusals()
            .map(|said| said.message.clone())
            .collect();
        assert!(refused.is_empty(), "{text}: {refused:?}");
        checked
    };
    for document in [
        format!("{OUTBOX}\n{routes}"),
        r#"(:mail/send! {:to "ada"})"#.into(),
    ] {
        let document = checked(&analyzer, &document);
        let (transaction, _) = dialog_notation::stage(
            stack.transaction(),
            &analyzer,
            &document,
            &notebook.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;
        analyzer.applied(&document);
    }
    let mut rows = Vec::new();
    for read in reads {
        let read = checked(&analyzer, read);
        let answers = dialog_notation::answer(&stack, &read, &notebook.operator).await;
        let mut found = Vec::new();
        for form in answers.forms {
            found.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.push(found);
    }
    Ok(rows)
}

/// What is accepted runs, for a form the named-channel contract newly
/// accepts (2860121f4; before, "needs a layer compatible with its
/// declaration"): a `deduce` reading a command kept in a named channel,
/// `(?i :mail/relay {:to ?t} :in channel:outbox)`, concludes of it during
/// the tick, as a `deduce` reading the default channel does, so an
/// inductive rule reading the conclusion keeps it; after the tick the
/// channel holds nothing and the conclusion holds of nothing.
#[dialog_common::test]
async fn it_deduces_from_a_command_in_a_named_channel_during_its_tick() -> Result<()> {
    let rows = routed(
        "(induce {:when   #{(?i :mail/send! {:to ?t})}
                  :assert #{(?i :mail/relay {:to ?t} :in channel:outbox)}})
(rule (deduce (?i :mail/got ?t)) (?i :mail/relay {:to ?t} :in channel:outbox))
(induce {:when   #{(?i :mail/got ?t)}
         :assert #{(?i :mail/kept* ?t)}})",
        &["(select (?i :mail/kept* ?t))", "(select (?i :mail/got ?t))"],
    )
    .await?;
    let [kept, got] = rows.as_slice() else {
        unreachable!("two reads");
    };
    assert!(
        matches!(kept.as_slice(), [row] if row.ends_with(r#":mail/kept* "ada")"#)),
        "{kept:?}"
    );
    assert!(got.is_empty(), "{got:?}");
    Ok(())
}

/// What is accepted runs, for several heads, which the named-channel contract
/// newly accepts (before, "needs a layer compatible with its
/// declaration"): its heads asserted together, one a command into a
/// named channel, which a rule reading the channel sees during the tick,
/// and one a fact kept in memory.
#[dialog_common::test]
async fn it_asserts_several_heads_one_into_a_named_channel() -> Result<()> {
    let rows = routed(
        "(induce {:when   #{(?i :mail/send! {:to ?t})}
         :assert #{(?i :mail/relay {:to ?t} :in channel:outbox) (?i :mail/log* ?t)}})
(induce {:when   #{(?i :mail/relay {:to ?t} :in channel:outbox)}
         :assert #{(?i :mail/relayed* ?t)}})",
        &[
            "(select (?i :mail/relayed* ?t))",
            "(select (?i :mail/log* ?t))",
        ],
    )
    .await?;
    let [relayed, log] = rows.as_slice() else {
        unreachable!("two reads");
    };
    assert!(
        matches!(relayed.as_slice(), [row] if row.ends_with(r#":mail/relayed* "ada")"#)),
        "{relayed:?}"
    );
    assert!(
        matches!(log.as_slice(), [row] if row.ends_with(r#":mail/log* "ada")"#)),
        "{log:?}"
    );
    Ok(())
}

/// A retract of a command in a named channel, by an `induce` or by an
/// effect's `(retract (?i :mail/relay {:to ?t} :in channel:outbox))`, is refused at
/// the check, `Error::Unsupported`, as a retract of one in the default
/// channel is: what retracting a command means is not decided. Accepted
/// (2860121f4), it retracted nothing, the rule reading the channel seeing
/// the command all the same. Refused, nothing of the document is staged.
#[dialog_common::test]
async fn it_refuses_retracting_a_command_in_a_named_channel() -> Result<()> {
    for retract in [
        "(induce {:when    #{(?i :mail/relay {:to ?t} :in channel:outbox)}
                  :retract #{(?i :mail/relay {:to ?t} :in channel:outbox)}})",
        "(rule (?i :mail/relay {:to ?t} :in channel:outbox) @name :mail/drop
           (retract (?i :mail/relay {:to ?t} :in channel:outbox)))",
        "(induce {:when    #{(?i :mail/send! {:to ?t})}
                  :retract #{(?i :mail/send! {:to ?t})}})",
    ] {
        let analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &format!("{OUTBOX}\n{retract}"));
        let errors: Vec<Error> = checked
            .refusals()
            .filter_map(|said| said.refusal.clone())
            .collect();
        assert!(
            matches!(errors.as_slice(), [Error::Unsupported(why)]
                if why.contains("retracts a command")),
            "{retract}: {errors:?}"
        );
        assert!(checked.steps().is_empty(), "{retract}");
    }
    Ok(())
}
