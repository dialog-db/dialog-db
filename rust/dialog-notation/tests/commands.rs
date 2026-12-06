//! Commands: a relation whose subject is derived. A command is claimed
//! with no subject, sent by asserting its fact with no subject, and
//! received by a rule's premise, which leaves the subject out or binds
//! the invocation to work under it. The entity of each of its facts, the
//! invocation, is derived from what the fact says, so the same command
//! with the same payload is the same invocation. Each phase's form, the
//! two refusals, and the todo list and the grocery list run on it.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::{self, Core, Definition, Relations};
use dialog_notation::{Analyzer, Error, Segment, Step, Syntax, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The todo list, its commands claimed with no subject.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// Bob's grocery list, its toggle claimed with no subject.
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
        .filter(|form| form.applies() == Some("claim"))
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
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{claims}\n{text}"));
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
            Step::Issue(statement) => Some(format!("issue {statement:?}")),
            _ => None,
        })
        .collect())
}

/// The rows `select` answers.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// A claim with no subject declares a relation whose subject is derived;
/// one of the same name with a subject is another signature, and both
/// are kept. A use with no subject resolves to the first, a write with a
/// subject to the second, and a read with a subject fits both.
#[dialog_common::test]
fn it_tells_a_derived_subject_from_an_entity_by_signature() -> Result<()> {
    let relations = relations(
        "(claim (:grocery/note text) {:the :demo.grocery/noted :cardinality :many :in :control})
         (claim (entity :grocery/note text) {:the :demo.grocery/note :cardinality :many})",
    )?;
    let claims = relations.claims("grocery/note");
    assert_eq!(
        claims
            .iter()
            .map(|claim| (claim.signature(), claim.subject))
            .collect::<Vec<_>>(),
        [
            ("(:grocery/note text)".to_string(), phase::Subject::Derived),
            (
                "(entity :grocery/note text)".to_string(),
                phase::Subject::Entity
            ),
        ]
    );
    assert_eq!(
        resolved(r#"(item:1 :grocery/note "x")"#, &relations).map_err(|(_, e)| e)?,
        core_form(
            r#"(induce {:assert #{(:memory claim/many {:the :demo.grocery/note :of item:1 :is "x"})}})"#
        )
    );
    assert_eq!(
        resolved(r#"(:grocery/note "x")"#, &relations).map_err(|(_, e)| e)?,
        core_form(
            r#"(induce {:when #{({:the :demo.grocery/noted :value "x"} entity/from ?invocation)}
                        :assert #{(:control claim/many
                                    {:the :demo.grocery/noted :of ?invocation :is "x"})}})"#
        )
    );
    let both = resolved(
        "(assert (?i :grocery/note \"y\") (?i :grocery/note ?n))",
        &relations,
    );
    assert!(
        matches!(&both, Err((_, Error::Several(_, heads, _))) if heads == &[
            "(:grocery/note text)".to_string(),
            "(entity :grocery/note text)".to_string(),
        ]),
        "{both:?}"
    );
    Ok(())
}

/// Expanding leaves a command as written: a fact with no subject among
/// an `induce`'s premises, in short names, and one on its own an
/// `assert` of it.
#[dialog_common::test]
fn it_expands_a_command_as_a_fact_with_no_subject() -> Result<()> {
    let mark = phase::read(TODO)?
        .into_iter()
        .find(|form| {
            form.operand().is_some_and(|operand| {
                operand
                    .items
                    .iter()
                    .any(|item| item.as_label() == Some("todo/mark-done"))
            })
        })
        .expect("todo/mark-done");
    let core = phase::expand(&mark)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    assert_eq!(
        core.form(),
        core_form(
            r#"(induce {:when   #{(:todo/complete {:todo ?todo})}
                        :assert #{(?todo :todo/status :done)}
                        :name   :todo/mark-done
                        :description "No receipt is wanted, so the rule leaves the invocation out."})"#
        )
    );
    let toggle = phase::read(GROCERY)?
        .into_iter()
        .find(|form| form.applies() == Some("assert"))
        .expect("the flip");
    let core = phase::expand(&toggle)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    assert_eq!(core.when[0].form, one("(:grocery/toggle {:item ?item})"));

    let send = one(r#"(:grocery/toggle {:item item:1})"#);
    let step = phase::expand_once(&send)
        .map_err(|(_, e)| e)?
        .expect("a step");
    assert_eq!(
        (step.step.as_str(), &step.form),
        ("fact", &one("(assert (:grocery/toggle {:item item:1}))"))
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
            "(assert (?item :grocery/done ?flipped)
               (:grocery/toggle {:item ?item})
               (?item :grocery/item {:done ?done})
               (?done boolean/not ?flipped))",
            &grocery
        )
        .map_err(|(_, e)| e)?,
        core_form(
            r#"(induce
                 {:when   #{(:control claim/many
                              {:the :demo.grocery/toggle :of _ :is {:item (entity ?item) ... _}})
                            (_ claim/many
                              {:the :demo.grocery/item :of ?item :is {:done (boolean ?done) ... _}})
                            (?done boolean/not ?flipped)}
                  :assert #{(:memory claim/one {:the :demo.grocery/done :of ?item :is ?flipped})}})"#
        )
    );
    let todo = relations(TODO)?;
    assert_eq!(
        resolved(
            "(assert* [(?todo :todo/title ?title :todo/status :todo)
                       (?list :list/item {?position ?todo})
                       (?task :command/status :done)]
               (?task :todo/create {:list ?list :title ?title :position ?position})
               ({:todo ?task} entity/from ?todo))",
            &todo
        )
        .map_err(|(_, e)| e)?,
        core_form(
            r#"(induce
                 {:when   #{(:control claim/many
                              {:the :app.todo/create :of ?task
                               :is {:list (entity ?list) :title (text ?title)
                                    :position (text ?position) ... _}})
                            ({:todo ?task} entity/from ?todo)}
                  :assert #{(:memory claim/one {:the :app.todo/title :of ?todo :is ?title})
                            (:memory claim/one {:the :app.todo/status :of ?todo :is :todo})
                            (:memory claim/one {:the {:domain :app.list.item :name ?position}
                                                :of ?list :is ?todo})
                            (:control claim/one {:the :dialog.command/status :of ?task :is :done})}})"#
        )
    );
    Ok(())
}

/// A send, as data or in a rule's head, resolves to the write and the
/// derivation of its entity: the `entity/from` formula in `:when`, the
/// variable it derives as `:of`. The primitive form prints, reads back
/// as itself, and compiles to what the written form compiles to.
#[dialog_common::test]
fn it_resolves_a_send_to_the_write_and_the_derivation_of_its_entity() -> Result<()> {
    let todo = relations(TODO)?;
    let data = r#"(:todo/create {:list list:home :title "Buy milk" :position "a"})"#;
    let primitive = r#"(induce
         {:when   #{({:the :app.todo/create :list list:home :position "a" :title "Buy milk"}
                     entity/from ?invocation)}
          :assert #{(:control claim/many
                      {:the :app.todo/create :of ?invocation
                       :is {:list list:home :position "a" :title "Buy milk"}})}})"#;
    let sent = resolved(data, &todo).map_err(|(_, e)| e)?;
    assert_eq!(sent, core_form(primitive));
    assert_eq!(
        sent.to_string(),
        "(induce {:when #{({:the :app.todo/create :list list:home :position \"a\" :title \"Buy \
         milk\"} entity/from ?invocation)} :assert #{(:control claim/many {:the :app.todo/create \
         :of ?invocation :is {:list list:home :position \"a\" :title \"Buy milk\"}})}})"
    );
    // Printed, it reads back as the same primitive form.
    let back = Definition::read(&one(&sent.to_string())).map_err(|(_, e)| e)?;
    assert_eq!(back.form(), sent);
    let claims = claims(TODO)?;
    let written = steps(&claims, data)?;
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(written[0].starts_with("issue "), "{written:?}");
    assert_eq!(steps(&claims, primitive)?, written);

    // In a head: the rule that sends it derives its entity when it runs.
    let head = "(assert (:todo/complete {:todo ?todo}) (?todo :todo/tag \"done\"))";
    let primitive = r#"(induce
         {:when   #{(_ claim/many {:the :app.todo/tag :of ?todo :is "done"})
                    ({:the :app.todo/complete :todo ?todo} entity/from ?invocation)}
          :assert #{(:control claim/many
                      {:the :app.todo/complete :of ?invocation :is {:todo ?todo}})}})"#;
    assert_eq!(
        resolved(head, &todo).map_err(|(_, e)| e)?,
        core_form(primitive)
    );
    let written = steps(&claims, head)?;
    assert_eq!(written.len(), 1, "{written:?}");
    assert!(written[0].starts_with("induce rule:"), "{written:?}");
    assert_eq!(steps(&claims, primitive)?, written);
    // A variable of the form's own is never taken for the entity.
    assert_eq!(
        resolved(
            "(assert (:todo/complete {:todo ?invocation}) (?invocation :todo/tag \"done\"))",
            &todo
        )
        .map_err(|(_, e)| e)?,
        core_form(
            r#"(induce
                 {:when   #{(_ claim/many {:the :app.todo/tag :of ?invocation :is "done"})
                            ({:the :app.todo/complete :todo ?invocation} entity/from ?invocation-2)}
                  :assert #{(:control claim/many
                              {:the :app.todo/complete :of ?invocation-2 :is {:todo ?invocation}})}})"#
        )
    );
    Ok(())
}

/// A relation whose subject is derived, asserted under a subject it
/// names, is refused, as data and in a head, at the subject; and nothing
/// is written.
#[dialog_common::test]
async fn it_refuses_a_command_asserted_under_a_subject_it_names() -> Result<()> {
    let claims = claims(TODO)?;
    let data = r#"(task:1 :todo/create {:list list:home :title "Buy milk" :position "a"})"#;
    let refused = refusals(&claims, data)?;
    let [(path, error)] = refused.as_slice() else {
        panic!("{refused:?}");
    };
    assert!(
        matches!(error, Error::Forged(fact) if fact == r#"(task:1 :todo/create {:list list:home :title "Buy milk" :position "a"})"#),
        "{error:?}"
    );
    let at = phase::read(&claims)?.len();
    assert_eq!(path, &vec![Segment::Item(at), Segment::Operator]);

    let head = r#"(assert (?task :todo/create {:list ?l :title "Buy milk" :position "a"})
                    (?l :list/name "Home"))"#;
    let refused = refusals(&claims, head)?;
    assert!(
        matches!(refused.as_slice(), [(path, Error::Forged(_))]
            if path == &vec![Segment::Item(at), Segment::Item(0), Segment::Operator]),
        "{refused:?}"
    );

    // Run, nothing of it is written.
    let mut notebook = Notebook::open().await?;
    notebook.submit(&accepted(true)?).await?;
    let before = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    let forged = notebook
        .submit(r#"(task:1 :todo/create {:list list:home :title "Forged" :position "z"})"#)
        .await;
    assert!(
        matches!(
            forged.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Forged(_)))
        ),
        "{forged:?}"
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
        before
    );
    Ok(())
}

/// A relation whose claim has a subject, written with none, is refused,
/// as data and in a head, at the relation: a subject left out by mistake
/// does not become a derived one. Nothing is written.
#[dialog_common::test]
async fn it_refuses_a_relation_of_an_entity_written_with_no_subject() -> Result<()> {
    let claims = claims(TODO)?;
    let refused = refusals(&claims, r#"(:todo/title "x")"#)?;
    let at = phase::read(&claims)?.len();
    assert!(
        matches!(refused.as_slice(), [(path, Error::Subjectless(fact))]
            if fact == r#"(:todo/title "x")"#
                && path == &vec![Segment::Item(at), Segment::Operator]),
        "{refused:?}"
    );
    let refused = refusals(
        &claims,
        r#"(assert (:todo/title "x") (?l :list/name "Home"))"#,
    )?;
    assert!(
        matches!(refused.as_slice(), [(path, Error::Subjectless(_))]
            if path == &vec![Segment::Item(at), Segment::Item(0), Segment::Operator]),
        "{refused:?}"
    );

    let mut notebook = Notebook::open().await?;
    notebook.submit(&accepted(true)?).await?;
    let before = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    let dropped = notebook.submit(r#"(:todo/title "Dropped")"#).await;
    assert!(
        matches!(
            dropped.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Subjectless(_)))
        ),
        "{dropped:?}"
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?x))").await?,
        before
    );
    Ok(())
}

/// What tells which invocation each todo was made under: a fact kept of
/// the todo, naming the invocation it was made under, as `:todo/add`
/// derives the todo from it.
const MADE_UNDER: &str = "
(claim (entity :todo/made-under entity) {:the :app.todo/made-under :cardinality :many})
(assert (?todo :todo/made-under ?task)
  (?task :todo/create {:list ?list :title ?title :position ?position})
  ({:todo ?task} entity/from ?todo))";

/// The forms of the todo list the notation accepts, as one document,
/// with or without the two `:todo/create` it sends as data. The two
/// queries of pages name `:site/param`, which nothing declares, and
/// `:list/remaining` counts rows (`tests/relations.rs`).
fn accepted(sends: bool) -> Result<String> {
    let parsed = dialog_notation::parse_document(TODO);
    let mut analyzer = Analyzer::new()?;
    let checked = dialog_notation::check_forms(&mut analyzer, TODO);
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
        if !sends && text.starts_with("(assert (:todo/create") {
            continue;
        }
        kept.push_str(&text);
        kept.push('\n');
    }
    Ok(kept)
}

/// The invocation of `:todo/create` with the members `payload`, and the
/// todo made under it, each as `entity/from` derives it when asked.
async fn derived(notebook: &mut Notebook, payload: &str) -> Result<(String, String)> {
    let found = rows(
        notebook,
        &format!(
            "(select (?todo :todo/made-under ?task)
               ({{:the :app.todo/create {payload}}} entity/from ?task)
               ({{:todo ?task}} entity/from ?todo))"
        ),
    )
    .await?;
    let [row] = found.as_slice() else {
        anyhow::bail!("{payload}: {found:?}");
    };
    let parts: Vec<&str> = row.trim_end_matches(')').split_whitespace().collect();
    Ok((parts[3].to_string(), parts[1].to_string()))
}

/// The todo list end to end: its data asserted, two `:todo/create` with
/// different payloads sent in one commit give two todos, uncrossed, each
/// made under its own invocation; `:todo/complete` and `:todo/rename`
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
        [r#"(app.list list:home name: "Home")"#]
    );
    assert!(
        rows(&mut notebook, "(select (?t :todo/title ?x))")
            .await?
            .is_empty()
    );

    notebook
        .submit(
            r#"(:todo/create {:list list:home :title "Buy milk" :position "a"})
               (:todo/create {:list list:home :title "Call the plumber" :position "b"})"#,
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
    assert_eq!(milk, "id:6wM1W765zQtP761uUVFkYJ9LUwGxkSkdz5niADDBMDto");
    assert_eq!(plumber, "id:5NBEV6aFEcJ799inUENnAfP3e9NiXKNcJSN4tgEycjB7");
    let mut made = rows(&mut notebook, "(select (?t :todo/made-under ?task))").await?;
    made.sort();
    let mut expected = vec![
        format!("(app.todo {milk} made-under: {milk_task})"),
        format!("(app.todo {plumber} made-under: {plumber_task})"),
    ];
    expected.sort();
    assert_eq!(made, expected);
    // Uncrossed: each todo has its own title, and sits at its own
    // position.
    let mut titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    titles.sort();
    let mut expected = vec![
        format!(r#"(app.todo {milk} title: "Buy milk")"#),
        format!(r#"(app.todo {plumber} title: "Call the plumber")"#),
    ];
    expected.sort();
    assert_eq!(titles, expected);
    assert_eq!(
        rows(&mut notebook, "(select (?l :list/item {?p ?t}))").await?,
        [
            format!("(app.list.item list:home a: {milk})"),
            format!("(app.list.item list:home b: {plumber})"),
        ]
    );

    // Completing the milk marks it done, and nothing else.
    notebook
        .submit(&format!("(:todo/complete {{:todo {milk}}})"))
        .await?;
    let mut statuses = rows(&mut notebook, "(select (?t :todo/status ?s))").await?;
    statuses.sort();
    let mut expected = vec![
        format!("(app.todo {milk} status: :done)"),
        format!("(app.todo {plumber} status: :todo)"),
    ];
    expected.sort();
    assert_eq!(statuses, expected);
    // Renaming the plumber retitles it, and nothing else.
    notebook
        .submit(&format!(
            r#"(:todo/rename {{:todo {plumber} :title "Call Mario"}})"#
        ))
        .await?;
    let mut titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    titles.sort();
    let mut expected = vec![
        format!(r#"(app.todo {milk} title: "Buy milk")"#),
        format!(r#"(app.todo {plumber} title: "Call Mario")"#),
    ];
    expected.sort();
    assert_eq!(titles, expected);

    // The same command with the same payload, sent twice in one commit,
    // its members in another order the second time, is one invocation:
    // one todo, made under it.
    notebook
        .submit(
            r#"(:todo/create {:list list:home :title "Water plants" :position "c"})
               (:todo/create {:position "c" :title "Water plants" :list list:home})"#,
        )
        .await?;
    let (water_task, water) = derived(
        &mut notebook,
        r#":list list:home :title "Water plants" :position "c""#,
    )
    .await?;
    let titled = |rows: &[String], title: &str| {
        rows.iter()
            .filter(|row| row.ends_with(&format!(r#"title: "{title}")"#)))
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
            r#"(:todo/create {:list list:home :title "Water plants" :position "c"})
               (claim (entity :list/watered boolean) {:the :app.list/watered :cardinality :one})
               (assert (:todo/create {:list ?l :title "Water plants" :position "c"})
                 (?l :list/watered true))
               (assert (:todo/create {:list ?l :title "Feed the cat" :position "d"})
                 (?l :list/watered true))"#,
        )
        .await?;
    notebook.submit("(list:home :list/watered true)").await?;
    let titles = rows(&mut notebook, "(select (?t :todo/title ?x))").await?;
    assert_eq!(titled(&titles, "Water plants"), 1, "{titles:?}");
    assert_eq!(titled(&titles, "Feed the cat"), 1, "{titles:?}");
    assert_eq!(titles.len(), 4, "{titles:?}");
    assert_eq!(
        rows(
            &mut notebook,
            &format!("(select ({water} :todo/made-under ?task))")
        )
        .await?,
        [format!("(app.todo {water} made-under: {water_task})")]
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
    let milk = "id:6wM1W765zQtP761uUVFkYJ9LUwGxkSkdz5niADDBMDto";
    notebook
        .submit(
            r#"; Flag a todo urgent.
               (assert (?todo :todo/tag "urgent")
                 :name :todo/flag
                 (:todo/flag {:todo ?todo}))

               (claim (:todo/flag {:todo entity})
                 {:the :app.todo/flag :cardinality :many :in :control})"#,
        )
        .await?;
    notebook
        .submit(&format!("(:todo/flag {{:todo {milk}}})"))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tag ?x))").await?,
        [format!(r#"(app.todo {milk} tag: "urgent")"#)]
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
            r#"(item:1 :grocery/name "milk" :grocery/done false)
               (item:2 :grocery/name "eggs" :grocery/done false)"#,
        )
        .await?;
    notebook.submit("(:grocery/toggle {:item item:1})").await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/item {:name ?n :done ?d}))"
        )
        .await?,
        [
            r#"(demo.grocery item:1 item: {:done true :name "milk"})"#,
            r#"(demo.grocery item:2 item: {:done false :name "eggs"})"#,
        ]
    );
    notebook.submit("(:grocery/toggle {:item item:1})").await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?i :grocery/item {:name ?n :done ?d}))"
        )
        .await?,
        [
            r#"(demo.grocery item:1 item: {:done false :name "milk"})"#,
            r#"(demo.grocery item:2 item: {:done false :name "eggs"})"#,
        ]
    );
    Ok(())
}

/// A keyword key is kept as written in every phase, and where it holds a
/// `/` or a `.`, which the name of an attribute cannot, it is refused
/// where it is compiled: nothing rewrites it into another name.
#[dialog_common::test]
fn it_refuses_a_keyword_key_no_attribute_can_be_named() -> Result<()> {
    let claims = "(claim (entity :doc/index {keyword any})
                    {:the :demo.doc/index :cardinality :many})";
    let refused = refusals(claims, "(doc:1 :doc/index {:todo/create 1})")?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))] if message.contains(":todo/create")),
        "{refused:?}"
    );
    let refused = refusals(
        claims,
        "(assert (doc:1 :doc/index {:todo ?e}) ({:todo/create ?e} entity/from ?e))",
    )?;
    assert!(
        matches!(refused.as_slice(), [(_, Error::Unsupported(message))] if message.contains(":todo/create")),
        "{refused:?}"
    );
    assert!(refusals(claims, "(doc:1 :doc/index {:todo 1})")?.is_empty());
    Ok(())
}
