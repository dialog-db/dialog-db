//! The way down, phase by phase (`guide/src/definitions.md`): Bob's
//! grocery forms read, expanded to `deduce` and `induce` in short names,
//! resolved to the primitive forms, and compiled; the primitive forms
//! read as input; claims told apart by signature; the primitive forms
//! held to the engine's premises; and each decision of 2026-12-06 the
//! notation now follows, or the engine limit it meets.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::{self, Core, Relations};
use dialog_notation::{Analyzer, Error, Segment, Step, Syntax, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Bob's forms: the claims, `item`, and the toggle.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// The forms of `text`, read.
fn forms(text: &str) -> Result<Vec<Syntax>> {
    Ok(phase::read(text)?)
}

/// The relations the claims and the concept of `text` declare, as the
/// analyzer declares them.
fn relations(text: &str) -> Result<Relations> {
    let mut relations = Relations::new();
    let refused = phase::declare(&forms(text)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    Ok(relations)
}

/// The form of `text` that applies `word`.
fn form(text: &str, word: &str) -> Result<Syntax> {
    forms(text)?
        .into_iter()
        .find(|form| form.applies() == Some(word))
        .ok_or_else(|| anyhow::anyhow!("no {word}"))
}

/// `text` read as one form, for comparing with one a phase gave.
fn one(text: &str) -> Syntax {
    dialog_notation::parse(text)
        .expect("reads")
        .into_iter()
        .next()
        .expect("one form")
}

/// `text`, a core form, read: the reader gives `(induce {:when …})`
/// as the call of its keys, and a phase the map; both read as one core
/// form, printed the one way.
fn core_form(text: &str) -> Syntax {
    Core::read(&one(text))
        .expect("a core form")
        .expect("a core form")
        .form()
}

/// Reading puts the comment above a form in it, as its `:description`,
/// right after its head (listing F2).
#[dialog_common::test]
fn it_reads_the_comment_above_a_form_as_its_description() -> Result<()> {
    assert_eq!(
        form(GROCERY, "assert")?,
        one(r#"(assert (?item :grocery/done ?flipped)
                 :description "Toggling an item flips whether it is done."
                 :name :grocery/flip
                 (:invoke! :grocery/toggle {:item ?item})
                 (?item :grocery/item {:done ?done})
                 (?done boolean/not ?flipped))"#)
    );
    Ok(())
}

/// Expanding the toggle takes one step, `assert`, to an `induce` in
/// short names (listing E1); `item` expands to a `deduce` named by its
/// relation (listing E2). A fact on its own takes two: to `assert`, and
/// on.
#[dialog_common::test]
fn it_expands_to_the_core_forms_one_step_at_a_time() -> Result<()> {
    let toggle = form(GROCERY, "assert")?;
    let step = phase::expand_once(&toggle)
        .map_err(|(_, error)| error)?
        .expect("a step");
    assert_eq!(step.step, "assert");
    assert!(step.path.is_empty());
    assert_eq!(
        step.form,
        core_form(
            r#"(induce
                 {:when        #{(:invoke! :grocery/toggle {:item ?item})
                                 (?item :grocery/item {:done ?done})
                                 (?done boolean/not ?flipped)}
                  :assert      #{(?item :grocery/done ?flipped)}
                  :name        :grocery/flip
                  :description "Toggling an item flips whether it is done."})"#
        )
    );
    // A core form expands no further, and reads back as itself.
    assert!(
        phase::expand_once(&step.form)
            .map_err(|(_, e)| e)?
            .is_none()
    );
    let core = Core::read(&step.form)
        .map_err(|(_, error)| error)?
        .expect("a core form");
    assert_eq!(core.form(), step.form);

    // A concept of a short name expands to its `deduce` alone, and
    // derives into the claim declared for it.
    let item = phase::expand_once(&form(GROCERY, "concept")?)
        .map_err(|(_, error)| error)?
        .expect("a step");
    assert_eq!(item.step, "concept");
    let [deduce] = item.forms().try_into().expect("one form");
    assert_eq!(
        deduce,
        core_form(
            r#"(deduce
                 {:when        #{(?item :grocery/name ?name)
                                 (?item :grocery/done ?done)}
                  :assert      #{(?item :grocery/item {:name ?name :done ?done})}
                  :name        :grocery/item
                  :description "Something on the list."})"#
        )
    );
    // One that writes its relation in full expands to two forms: the
    // claim of it, its members the variables its body binds, and the
    // `deduce`.
    let full = phase::expand_once(&one(
        "(concept (?item :demo.grocery/entry {:name ?name}) (?item :grocery/name ?name))",
    ))
    .map_err(|(_, error)| error)?
    .expect("a step");
    let [claim, deduce] = full.forms().try_into().expect("two forms");
    assert_eq!(
        claim,
        one("(claim (entity :demo.grocery/entry {:name ?name})
               {:the :demo.grocery/entry :cardinality :many})")
    );
    assert_eq!(
        deduce,
        core_form(
            r#"(deduce {:when #{(?item :grocery/name ?name)}
                        :assert #{(?item :demo.grocery/entry {:name ?name})}
                        :name :demo.grocery/entry})"#
        )
    );

    let fact = one("(item:1 :grocery/done false)");
    let first = phase::expand_once(&fact)
        .map_err(|(_, e)| e)?
        .expect("a step");
    assert_eq!(
        (first.step.as_str(), &first.form),
        ("fact", &one("(assert (item:1 :grocery/done false))"))
    );
    let second = phase::expand_once(&first.form)
        .map_err(|(_, e)| e)?
        .expect("a step");
    assert_eq!(
        second.form,
        core_form("(induce {:assert #{(item:1 :grocery/done false)}})")
    );
    Ok(())
}

/// Resolving the toggle gives the primitive `induce` (listing R1, with
/// the record of the command and of `item` each one value), and a use
/// for each short name, with the part it produced (listing U).
#[dialog_common::test]
fn it_resolves_the_toggle_to_its_primitive_form_and_its_uses() -> Result<()> {
    let relations = relations(GROCERY)?;
    let core = phase::expand(&form(GROCERY, "assert")?)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    let resolved = phase::resolve(&core, &relations).map_err(|(_, e)| e)?;
    assert_eq!(
        resolved.primitive.form(),
        core_form(
            r#"(induce
                 {:when   #{(:control claim/many
                              {:the :demo.grocery/toggle :of :invoke!
                               :is {:item (entity ?item) ... _}})
                            (_ claim/many
                              {:the :demo.grocery/item :of ?item
                               :is {:done (boolean ?done) ... _}})
                            (?done boolean/not ?flipped)}
                  :assert #{(:memory claim/one
                              {:the :demo.grocery/done :of ?item :is ?flipped})}
                  :name        :grocery/flip
                  :description "Toggling an item flips whether it is done."})"#
        )
    );
    let uses: Vec<String> = resolved
        .uses
        .iter()
        .map(|used| {
            let printed = used.form().to_string();
            // The reference of a claim is a hash: shown as its kind.
            printed
                .split_whitespace()
                .map(|word| match word.split_once(':') {
                    Some((kind @ ("claim" | "concept"), _)) => format!("{kind}:‹›"),
                    _ => word.to_string(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    assert_eq!(
        uses,
        [
            "{:name :grocery/toggle :refers claim:‹› :produced [:when 0]}",
            "{:name :grocery/item :refers claim:‹› :produced [:when 1]}",
            "{:name :grocery/done :refers claim:‹› :produced [:assert 0]}",
        ]
    );

    let item = phase::expand(&form(GROCERY, "concept")?)
        .map_err(|(_, e)| e)?
        .expect("a core form");
    assert_eq!(
        phase::resolve(&item, &relations)
            .map_err(|(_, e)| e)?
            .primitive
            .bare()
            .form(),
        core_form(
            r#"(deduce
                 {:when   #{(_ claim/one {:the :demo.grocery/name :of ?item :is (text ?name)})
                            (_ claim/one {:the :demo.grocery/done :of ?item :is (boolean ?done)})}
                  :assert #{(_ claim/many {:the :demo.grocery/item :of ?item
                                           :is {:name ?name :done ?done}})}})"#
        )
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

/// The primitive forms, given as text, compile to the rules the written
/// forms do: the same entities.
#[dialog_common::test]
fn it_compiles_the_primitive_forms_to_the_rules_the_written_ones_compile_to() -> Result<()> {
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| form.applies() == Some("claim"))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let written = rules(GROCERY, "")?;
    assert_eq!(written.len(), 2, "{written:?}");
    let primitive = rules(
        &claims,
        r#"(deduce
             {:when   #{(_ claim/one {:the :demo.grocery/name :of ?item :is (text ?name)})
                        (_ claim/one {:the :demo.grocery/done :of ?item :is (boolean ?done)})}
              :assert #{(_ claim/many {:the :demo.grocery/item :of ?item
                                       :is {:name ?name :done ?done}})}})
           (induce
             {:when   #{(:control claim/many
                          {:the :demo.grocery/toggle :of :invoke!
                           :is {:item (entity ?item) ... _}})
                        (_ claim/many
                          {:the :demo.grocery/item :of ?item
                           :is {:done (boolean ?done) ... _}})
                        (?done boolean/not ?flipped)}
              :assert #{(:memory claim/one
                          {:the :demo.grocery/done :of ?item :is ?flipped})}})"#,
    )?;
    assert_eq!(primitive, written);
    Ok(())
}

/// The compile step's result names the rule as its `:name` said, and
/// keeps the name out of the rule: the same rule with another name is
/// the same entity.
#[dialog_common::test]
fn it_gives_the_name_after_a_head_from_the_compile_step() -> Result<()> {
    let relations = relations(GROCERY)?;
    let compile = |text: &str| -> Result<phase::Compiled> {
        let core = phase::expand(&one(text))
            .map_err(|(_, e)| e)?
            .expect("a core form");
        let resolved = phase::resolve(&core, &relations).map_err(|(_, e)| e)?;
        Ok(phase::compile(&resolved.primitive, &relations)?)
    };
    let flip = compile(
        "(assert (?item :grocery/done ?flipped) :name :grocery/flip
           (:invoke! :grocery/toggle {:item ?item})
           (?item :grocery/done ?done) (?done boolean/not ?flipped))",
    )?;
    let invert = compile(
        "(assert (?item :grocery/done ?flipped) :name :grocery/invert
           (:invoke! :grocery/toggle {:item ?item})
           (?item :grocery/done ?done) (?done boolean/not ?flipped))",
    )?;
    assert_eq!(flip.name, Some(one(":grocery/flip")));
    assert_eq!(invert.name, Some(one(":grocery/invert")));
    let entity = |compiled: &phase::Compiled| match compiled.steps.as_slice() {
        [Step::Induce(rule)] => rule.this().to_string(),
        other => panic!("{other:?}"),
    };
    assert_eq!(entity(&flip), entity(&invert));
    Ok(())
}

/// The toggle runs: a command flips an item's flag, through the concept,
/// whose record is one value.
#[dialog_common::test]
async fn it_runs_the_toggle() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(r#"(item:1 :grocery/name "milk" :grocery/done false)"#)
        .await?;
    notebook
        .submit("(:invoke! :grocery/toggle {:item item:1})")
        .await?;
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(demo.grocery item:1 done: true)"]
    );
    assert_eq!(
        notebook
            .submit("(select (?i :grocery/item {:name ?n}))")
            .await?
            .0,
        [r#"(demo.grocery item:1 item: {:done true :name "milk"})"#]
    );
    notebook
        .submit("(:invoke! :grocery/toggle {:item item:1})")
        .await?;
    assert_eq!(
        notebook.submit("(select (?i :grocery/done ?d))").await?.0,
        ["(demo.grocery item:1 done: false)"]
    );
    Ok(())
}

/// Two claims of one name and different value types are both kept; a use
/// resolves to the one its terms fit. A use that fits both is refused,
/// naming both, and one that fits neither, naming both.
#[dialog_common::test]
fn it_tells_claims_of_one_name_apart_by_their_signature() -> Result<()> {
    let claims = "(claim (entity :grocery/size text) {:the :demo.grocery/label :cardinality :one})
       (claim (entity :grocery/size natural) {:the :demo.grocery/count :cardinality :one})";
    let relations = relations(claims)?;
    let resolve = |text: &str| {
        let core = phase::expand(&one(text))?.expect("a core form");
        phase::resolve(&core, &relations).map(|resolved| resolved.primitive.bare().form())
    };
    assert_eq!(
        resolve("(item:1 :grocery/size \"large\")").map_err(|(_, e)| e)?,
        core_form(
            r#"(induce {:assert #{(:memory claim/one {:the :demo.grocery/label :of item:1 :is "large"})}})"#
        )
    );
    assert_eq!(
        resolve("(item:1 :grocery/size 3)").map_err(|(_, e)| e)?,
        core_form(
            r#"(induce {:assert #{(:memory claim/one {:the :demo.grocery/count :of item:1 :is 3})}})"#
        )
    );
    assert_eq!(
        resolve("(assert (?i :grocery/size 3) (?i :grocery/size (text ?s)))")
            .map_err(|(_, e)| e)?,
        core_form(
            r#"(induce {:when #{(_ claim/one {:the :demo.grocery/label :of ?i :is (text ?s)})}
                        :assert #{(:memory claim/one {:the :demo.grocery/count :of ?i :is 3})}})"#
        )
    );
    let ambiguous = resolve("(assert (?i :grocery/size 3) (?i :grocery/size ?s))");
    assert!(
        matches!(&ambiguous, Err((_, Error::Several(_, heads, _))) if heads == &[
            "(entity :grocery/size text)".to_string(),
            "(entity :grocery/size natural)".to_string(),
        ]),
        "{ambiguous:?}"
    );
    let unfitting = resolve("(item:1 :grocery/size true)");
    assert!(
        matches!(&unfitting, Err((_, Error::Unfitting(_, claims))) if claims.len() == 2),
        "{unfitting:?}"
    );
    Ok(())
}

/// A refusal raised by the resolve phase is said at the part of the form
/// as written: here the relation of the second relation of a fact
/// written with two, which expanding made a member of its own.
#[dialog_common::test]
fn it_says_a_refusal_of_the_resolve_phase_at_the_written_part() -> Result<()> {
    let text = format!(
        "{GROCERY}\n(assert (?i :grocery/done true)\n  (?i :grocery/name ?n :grocery/price ?p))"
    );
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &text);
    let refused: Vec<_> = checked.refusals().collect();
    let [refused] = refused.as_slice() else {
        panic!("{refused:?}");
    };
    assert!(matches!(&refused.refusal, Some(Error::Undeclared(name)) if name == ":grocery/price"));
    assert_eq!(
        refused.path,
        vec![Segment::Item(7), Segment::Item(1), Segment::Item(2)]
    );
    let span = refused.span.expect("a place");
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(
        &lines[span.start.line as usize][span.start.column as usize..],
        ":grocery/price ?p))"
    );
    Ok(())
}

/// Every kind of premise a stored rule body holds on this branch has a
/// primitive spelling, both ways: read, made the engine's premise, and
/// given back, it is the form it was. A concept read, which the compile
/// step makes of every fact, is given back a fact a field.
#[dialog_common::test]
fn it_spells_every_kind_of_engine_premise_both_ways() -> Result<()> {
    use dialog_notation::phase::{Premise, engine};
    use dialog_query::Proposition;
    use dialog_query::constraint::Constraint;
    let kind = |proposition: &Proposition| match proposition {
        Proposition::Attribute(_) => "attribute",
        Proposition::OptionalAttribute(_) => "optional attribute",
        Proposition::Concept(_) => "concept",
        Proposition::Formula(_) => "formula",
        Proposition::Constraint(Constraint::Equality(_)) => "==",
        Proposition::Constraint(Constraint::LessThan(_)) => "<",
        Proposition::Constraint(Constraint::AtMost(_)) => "<=",
        Proposition::Constraint(Constraint::GreaterThan(_)) => ">",
        Proposition::Constraint(Constraint::AtLeast(_)) => ">=",
        Proposition::Constraint(Constraint::StartsWith(_)) => "starts-with",
        Proposition::Constraint(Constraint::TypeOf(_)) => "type",
        Proposition::Constraint(Constraint::Coalesce(_)) => "coalesce",
        Proposition::Resolver(_) => "resolver",
    };
    for (text, expected) in [
        (
            "(_ claim/one {:the :demo.grocery/done :of ?item :is (boolean ?done)})",
            "attribute",
        ),
        (
            "(:control claim/many {:the :demo.grocery/toggle :of :invoke! :is ?payload})",
            "attribute",
        ),
        (
            "(_ claim/one {:the :demo.todo/due :of ?todo :is (option (text ?due))})",
            "optional attribute",
        ),
        ("(?done boolean/not ?flipped)", "formula"),
        ("({:of ?n :with 1} math/sum ?total)", "formula"),
        ("(?a = ?b)", "=="),
        ("(?n < 10)", "<"),
        ("(?n <= 10)", "<="),
        ("(?n > 10)", ">"),
        ("(?n >= 10)", ">="),
        (r#"(?name starts-with "Oat")"#, "starts-with"),
        ("(text ?name)", "type"),
        ("({:source ?a :fallback ?b} coalesce ?c)", "coalesce"),
        ("({:of ?node} tree/block {:bytes ?bytes})", "resolver"),
    ] {
        let premise = Premise::read(&one(text))?;
        let proposition = engine::proposition(&premise)?;
        assert_eq!(kind(&proposition), expected, "{text}");
        let back = engine::premises(&proposition)?;
        assert_eq!(
            back,
            std::slice::from_ref(&premise),
            "{text}: {proposition:?}"
        );
        assert_eq!(back[0].form().to_string(), one(text).to_string(), "{text}");
    }
    // A fact as the compile step makes it: a concept read of one field.
    let relations = relations(GROCERY)?;
    let compiled = phase::compile(
        &phase::Definition::read(&one(
            "(deduce {:when #{(_ claim/one {:the :demo.grocery/name :of ?item :is (text ?name)})}
                      :assert #{(_ claim/many {:the :demo.grocery/tag :of ?item :is ?name})}})",
        ))
        .map_err(|(_, e)| e)?,
        &relations,
    )?;
    let [Step::Deduce(rule)] = compiled.steps.as_slice() else {
        panic!("{:?}", compiled.steps);
    };
    let when = &rule.descriptor().when;
    assert_eq!(kind(&when[0]), "concept");
    let back = engine::premises(&when[0])?;
    let [Premise::Fact(fact)] = back.as_slice() else {
        panic!("{back:?}");
    };
    assert_eq!(fact.the, phase::The::Attribute("demo.grocery/name".into()));
    assert_eq!(fact.selector, phase::Selector::One);
    assert!(
        fact.is.to_string().starts_with("(text ?"),
        "{}",
        fact.form()
    );
    Ok(())
}

/// A record may hold a member that may be missing, `(option text)`, in
/// every phase: in a claim's value type, in a premise's record, in a
/// head. A command with `:due` and one without are each read back by a
/// rule that reads `(option ?due)`, and the todo of the one without has
/// no due date (`design/relations/haiku/guide.md`, "Commands").
#[dialog_common::test]
async fn it_reads_and_writes_a_member_that_may_be_missing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(claim (:invoke! :todo/create {:title text :due (option text)})
                 {:the :app.todo/create :cardinality :many :in :control})
               (claim (entity :todo/title text) {:the :app.todo/title :cardinality :one})
               (claim (entity :todo/due text) {:the :app.todo/due :cardinality :one})
               (claim (entity :todo/card {:title text :due (option text)})
                 {:the :app.todo/card :cardinality :one})

               (assert* [(?todo :todo/title ?title :todo/due (option ?due))
                         (?todo :todo/card {:title ?title :due (option ?due)})]
                 (:invoke! :todo/create {:title ?title :due (option ?due)})
                 ({:title ?title} entity/from ?todo))"#,
        )
        .await?;
    notebook
        .submit(
            r#"(:invoke! :todo/create {:title "Buy milk" :due "today"})
               (:invoke! :todo/create {:title "Call mom"})"#,
        )
        .await?;
    let titles = notebook.submit("(select (?t :todo/title ?x))").await?.0;
    assert_eq!(titles.len(), 2, "{titles:?}");
    let dues = notebook.submit("(select (?t :todo/due ?d))").await?.0;
    assert_eq!(dues.len(), 1, "{dues:?}");
    assert!(dues[0].ends_with(r#"due: "today")"#), "{dues:?}");
    let mut cards: Vec<String> = notebook
        .submit("(select (?t :todo/card {:title ?x :due (option ?d)}))")
        .await?
        .0
        .into_iter()
        .map(|row| {
            row.split_once(" card: ")
                .map(|(_, card)| card.to_string())
                .unwrap_or(row)
        })
        .collect();
    cards.sort();
    assert_eq!(
        cards,
        [
            r#"{:due "today" :title "Buy milk"})"#,
            r#"{:title "Call mom"})"#,
        ]
    );
    Ok(())
}

/// A record's member is written with a keyword, `{:text entity}`, and a
/// dictionary's key type with a bare type word, `{text entity}`: two
/// things, in a claim and in a fact, read and printed apart.
#[dialog_common::test]
async fn it_tells_a_member_named_as_a_type_word_from_a_dictionary() -> Result<()> {
    let record =
        one("(claim (entity :doc/meta {:text text}) {:the :demo.doc/meta :cardinality :one})");
    let dictionary =
        one("(claim (entity :doc/index {text entity}) {:the :demo.doc/index :cardinality :one})");
    assert_eq!(
        record.to_string(),
        "(claim (entity :doc/meta {:text text}) {:the :demo.doc/meta :cardinality :one})"
    );
    assert_eq!(
        dictionary.to_string(),
        "(claim (entity :doc/index {text entity}) {:the :demo.doc/index :cardinality :one})"
    );
    let typed = |claim: &Syntax| -> Result<phase::Type> {
        Ok(phase::Claim::read(claim).map_err(|(_, e)| e)?.value)
    };
    assert!(matches!(typed(&record)?, phase::Type::Record(members) if members[0].0 == "text"));
    assert!(matches!(typed(&dictionary)?, phase::Type::Keyed { key, .. } if key == "text"));

    let mut notebook = Notebook::open().await?;
    notebook.submit(&format!("{record}\n{dictionary}")).await?;
    notebook
        .submit(r#"(doc:1 :doc/meta {:text "hello"}) (doc:1 :doc/index {"intro" doc:2})"#)
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?d :doc/meta {:text ?t}))")
            .await?
            .0,
        [r#"(demo.doc doc:1 meta: {:text "hello"})"#]
    );
    assert_eq!(
        notebook.submit("(select (?d :doc/index {?k ?v}))").await?.0,
        ["(demo.doc.index doc:1 intro: doc:2)"]
    );
    Ok(())
}

/// A relation named by a variable resolves to a fact whose `:the` is the
/// variable. The engine wakes no rule through one (`on_entities`,
/// `rust/dialog-query/src/rule/statement.rs:210-237`), so the compile
/// step ranges it over the claims on its subject as they are then: a
/// command claimed after the rule is compiled does not wake it. That is
/// a known defect, pinned here so that its fix is seen.
#[dialog_common::test]
async fn it_ranges_a_variable_relation_at_compile_and_misses_a_later_claim() -> Result<()> {
    let claims = r#"(claim (entity :grocery/note text) {:the :demo.grocery/note :cardinality :many})
        (claim (:invoke! :grocery/add {:title text})
          {:the :demo.grocery/add :cardinality :many :in :control})"#;
    let rule = r#"(assert (?t :grocery/note "invoked")
        (:invoke! ?command ?payload)
        ({:payload ?payload} entity/from ?t))"#;
    let relations = relations(claims)?;
    let core = phase::expand(&one(rule))
        .map_err(|(_, e)| e)?
        .expect("a core form");
    assert_eq!(
        phase::resolve(&core, &relations)
            .map_err(|(_, e)| e)?
            .primitive
            .form(),
        core_form(
            r#"(induce {:when #{(:control claim/many {:the ?command :of :invoke! :is ?payload})
                                ({:payload ?payload} entity/from ?t)}
                        :assert #{(:memory claim/many
                                    {:the :demo.grocery/note :of ?t :is "invoked"})}})"#
        )
    );
    let mut notebook = Notebook::open().await?;
    notebook.submit(&format!("{claims}\n{rule}")).await?;
    notebook
        .submit(
            "(claim (:invoke! :grocery/drop {:title text})
               {:the :demo.grocery/drop :cardinality :many :in :control})",
        )
        .await?;
    notebook
        .submit(r#"(:invoke! :grocery/drop {:title "milk"})"#)
        .await?;
    // The defect: the command claimed later wakes nothing.
    assert!(
        notebook
            .submit("(select (?t :grocery/note ?n))")
            .await?
            .0
            .is_empty()
    );
    notebook
        .submit(r#"(:invoke! :grocery/add {:title "milk"})"#)
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?t :grocery/note ?n))")
            .await?
            .0
            .len(),
        1
    );
    Ok(())
}

/// A keyword used as a dictionary's key is kept as written in every
/// form up to compile: only the compile step stores `:todo/create` as
/// `todo-create`, the name half of an attribute being a symbol with no
/// `/` (`dialog-corpus/src/model/symbol.rs:68-95`).
#[dialog_common::test]
fn it_keeps_a_keyword_key_as_written_up_to_compile() -> Result<()> {
    let claims = r#"(claim (entity :perform! {keyword any})
          {:the :dialog.command/perform :cardinality :many :in :control})
        (claim (entity :command/status [:done :failed])
          {:the :dialog.command/status :cardinality :one :in :control})"#;
    let relations = relations(claims)?;
    let core = phase::expand(&one(
        "(assert (?task :command/status :done) (?task :perform! {:todo/create {:title ?t}}))",
    ))
    .map_err(|(_, e)| e)?
    .expect("a core form");
    assert_eq!(
        phase::resolve(&core, &relations)
            .map_err(|(_, e)| e)?
            .primitive
            .form(),
        core_form(
            r#"(induce {:when #{(:control claim/many
                                  {:the {:domain :dialog.command.perform :name :todo/create}
                                   :of ?task :is {:title ?t}})}
                        :assert #{(:control claim/one
                                    {:the :dialog.command/status :of ?task :is :done})}})"#
        )
    );
    Ok(())
}

/// The refusals `text` meets, after `GROCERY`'s claims alone.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let claims: String = forms(GROCERY)?
        .iter()
        .filter(|form| form.applies() == Some("claim"))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{claims}\n{text}"));
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Every `:the` is `domain/name`, its domain holding a `.`.
#[dialog_common::test]
fn it_refuses_an_attribute_whose_domain_has_no_dot() -> Result<()> {
    let refused =
        refusals("(claim (entity :grocery/size text) {:the :grocery/size :cardinality :one})")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("dotted domain")),
        "{refused:?}"
    );
    assert!(
        refusals(
            "(claim (entity :grocery/size text) {:the :demo.grocery/size :cardinality :one})"
        )?
        .is_empty()
    );
    Ok(())
}

/// A concept's relation is the claim declared for it, or written in
/// full in its head; otherwise the concept is refused, naming the
/// relation and saying both. A concept says no `:the`.
#[dialog_common::test]
async fn it_takes_a_concepts_relation_from_a_claim_or_from_its_head() -> Result<()> {
    let concept = "(concept (?item :grocery/entry {:name ?name})
       (?item :grocery/name ?name))";
    let refused = refusals(concept)?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)]
            if message.contains("`:grocery/entry`")
                && message.contains("declare a claim for it")
                && message.contains("write the relation in full")),
        "{refused:?}"
    );
    assert!(
        refusals(&format!(
            "(claim (entity :grocery/entry {{:name text}}) {{:the :demo.grocery/entry :cardinality :many}})
             {concept}"
        ))?
        .is_empty()
    );
    let said = refusals(
        "(concept (?item :grocery/entry {:name ?name}) :the :demo.grocery/entry
           (?item :grocery/name ?name))",
    )?;
    assert!(
        matches!(said.as_slice(), [Error::Refused(message)] if message.contains("says `:the`")),
        "{said:?}"
    );
    // Written in full, the relation is the attribute, and a read of it
    // is answered the record.
    let mut notebook = Notebook::open().await?;
    notebook.submit(GROCERY).await?;
    notebook
        .submit(
            r#"(concept (?item :demo.grocery/entry {:name ?name}) (?item :grocery/name ?name))
               (item:1 :grocery/name "milk")"#,
        )
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?i :demo.grocery/entry {:name ?n}))")
            .await?
            .0,
        [r#"(demo.grocery item:1 entry: {:name "milk"})"#]
    );
    Ok(())
}
