//! The core's own forms: `(unless …)` among a rule's premises, the writes
//! made once, `(assert FACT)` and `(retract FACT)`, a command on its own,
//! and the entity of a fact written with no subject (#1232).
//!
//! What no longer reads is refused with its own variant and writes
//! nothing; what reads runs.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Segment, Step};

#[path = "support/session.rs"]
mod session;

use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "
(concept :n/a :the xyz.n/a :as text)
(concept :n/b :the xyz.n/b :as text)
(concept :n/tag :the xyz.n/tag :as text)
(concept :n/note :the xyz.n/note :as {:x text})
(concept :n/copy :the xyz.n/copy :as {:x text})
(concept :n/go :the xyz.n/go :as {:x text})
(concept :n/went :the xyz.n/went :as {:to entity})
(rule (?task :n/go! {:x _}) @name :n/hear (assert (n:log :n/went* {:to ?task})))";

/// What the check refuses `text` with, after [`CLAIMS`].
fn refusals(text: &str) -> Result<Vec<Error>> {
    Ok(check(&Analyzer::new()?, &format!("{CLAIMS}\n{text}"))
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// The identities of the rules `text` compiles to, after [`CLAIMS`].
fn identities(text: &str) -> Result<Vec<String>> {
    let checked = check(&Analyzer::new()?, &format!("{CLAIMS}\n{text}"));
    let refused: Vec<_> = checked.refusals().collect();
    anyhow::ensure!(refused.is_empty(), "{text}: {refused:?}");
    let effects = 1;
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .skip(effects)
        .collect())
}

/// A notebook that holds [`CLAIMS`].
async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    anyhow::ensure!(said.is_empty(), "{said:?}");
    Ok(notebook)
}

/// The rows `select` answers, in order of their text.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let mut rows = notebook.submit(select).await?.0;
    rows.sort();
    Ok(rows)
}

/// What the notation no longer reads, or never read, as a form of its own
/// is refused with the variant that says why, and the document it stands
/// in writes nothing, the good write beside it among what is not written.
#[dialog_common::test]
async fn it_refuses_what_is_not_written_so_and_writes_nothing() -> Result<()> {
    type Refused = fn(&Error) -> bool;
    let cases: [(&str, Refused, &str); 27] = [
        (
            r#"(n:1 :n/a "x")"#,
            |error| matches!(error, Error::Bare(..)),
            r#"say `(assert (n:1 :n/a "x"))`"#,
        ),
        (
            r#"(:n/note {:x "x"})"#,
            |error| matches!(error, Error::PlaceUnsaid(..)),
            "write `:n/note!` to send it as a command",
        ),
        // A command on its own names no entity: one of an entity is
        // written with its word.
        (
            r#"(n:1 :n/go! {:x "x"})"#,
            |error| matches!(error, Error::Bare(..)),
            "naming no entity",
        ),
        (
            r#"(assert* [(n:1 :n/a "x") (n:1 :n/b "y")])"#,
            |error| matches!(error, Error::Retired(..)),
            "write each fact in its own `(assert …)`",
        ),
        (
            r#"(retract* [(n:1 :n/a "x")])"#,
            |error| matches!(error, Error::Retired(..)),
            "write each fact in its own `(retract …)`",
        ),
        (
            r#"(induce {:when #{(?n :n/a ?x)} :unless #{(?n :n/b _)} :assert #{(?n :n/tag* ?x)}})"#,
            |error| matches!(error, Error::Retired(..)),
            "as a premise of its own, `(unless ",
        ),
        (
            r#"(retract (?n :n/a "x") (?n :n/b _))"#,
            |error| matches!(error, Error::PremisedWrite(_)),
            "write a rule",
        ),
        (
            r#"(retract (n:1 :n/a "x") :when #{(n:1 :n/b _)})"#,
            |error| matches!(error, Error::PremisedWrite(_)),
            "write a rule",
        ),
        // The premises of an `assert` follow its head: `:when` is the map's.
        (
            r#"(assert (n:1 :n/a "x") :when #{(n:1 :n/b _)})"#,
            |error| matches!(error, Error::Unread(_)),
            "`:when` is written on a form",
        ),
        (
            r#"(assert (n:1 :n/a "x") :assert #{(n:1 :n/b "x")})"#,
            |error| matches!(error, Error::Refused(_)),
            "write each fact in its own",
        ),
        (
            "(assert (:n/note {:x ?x}))",
            |error| matches!(error, Error::Refused(_)),
            "(:n/note {:x ?x}) is written once",
        ),
        (
            "(:n/go! {:x ?x})",
            |error| matches!(error, Error::Refused(_)),
            "(:n/go! {:x ?x}) is written once",
        ),
        // Nothing binds a variable of a write made once, however its
        // fact is written, and no refusal says to write one so.
        (
            r#"(?n :n/go! {:x "x"})"#,
            |error| matches!(error, Error::Bare(..)),
            "say `(assert FACT)` of it with its entity and its values written out",
        ),
        (
            r#"(_ :n/a "x")"#,
            |error| matches!(error, Error::Bare(..)),
            "say `(assert FACT)` of it with its entity and its values written out",
        ),
        (
            r#"(assert (?n :n/go! {:x "x"}))"#,
            |error| matches!(error, Error::Refused(_)),
            "or invoke it from a rule whose premises bind it, `(rule premise… (assert FACT))`",
        ),
        // A command is not retracted, whether its entity is left out, left
        // open or written out, and no refusal says to write it another way.
        (
            r#"(retract (:n/go! {:x "x"}))"#,
            |error| matches!(error, Error::Unsupported(_)),
            "retracts a command: what that means is not decided",
        ),
        (
            r#"(retract (:n/go {:x "x"} :in :channel))"#,
            |error| matches!(error, Error::Unsupported(_)),
            "retracts a command: what that means is not decided",
        ),
        (
            r#"(retract (?n :n/go! {:x "x"}))"#,
            |error| matches!(error, Error::Unsupported(_)),
            "retracts a command: what that means is not decided",
        ),
        (
            r#"(retract (n:1 :n/go! {:x "x"}))"#,
            |error| matches!(error, Error::Unsupported(_)),
            "retracts a command: what that means is not decided",
        ),
        (
            r#"(assert (?n :n/a "x"))"#,
            |error| matches!(error, Error::Refused(_)),
            r#"(?n :n/a "x") is written once and leaves its entity open: this `assert`"#,
        ),
        (
            r#"(retract (?n :n/a "x"))"#,
            |error| matches!(error, Error::Refused(_)),
            r#"(?n :n/a "x") is written once and leaves its entity open: this `retract`"#,
        ),
        (
            r#"(assert (:memory claim-one {:the :xyz.n/a :of ?n :is "x"}))"#,
            |error| matches!(error, Error::Refused(_)),
            "leaves its entity open: this `assert`",
        ),
        // The short form of a rule has no `:when`.
        (
            r#"(rule (deduce (?n :n/b ?x)) :unless #{(?n :n/tag* "s")} (?n :n/a ?x))"#,
            |error| matches!(error, Error::Retired(..)),
            "as a premise of its own, `(unless ",
        ),
        // One attribute has one value.
        (
            r#"(assert (n:1 :n/a "x") :name :a/b :name :a/c)"#,
            |error| matches!(error, Error::Refused(_)),
            "says `:name` twice",
        ),
        (
            r#"(retract (n:1 :n/a "x") :description "one" :description "two")"#,
            |error| matches!(error, Error::Refused(_)),
            "says `:description` twice",
        ),
        // Of two such, the same one is named in either order.
        (
            r#"(assert (n:1 :n/a "x") :name :a/b :name :a/c :description "1" :description "2")"#,
            |error| matches!(error, Error::Refused(_)),
            "says `:description` twice",
        ),
        (
            r#"(retract (:n/a "x"))"#,
            |error| matches!(error, Error::Subjectless(_)),
            r#"(:n/a "x") names no entity"#,
        ),
    ];
    let mut notebook = notebook().await?;
    for (text, refused, says) in cases {
        let found = refusals(text)?;
        assert!(
            matches!(found.as_slice(), [error] if refused(error) && error.to_string().contains(says)),
            "{text}: {found:?}"
        );
        assert!(
            !found[0].to_string().contains("?invocation"),
            "{text}: said by a name its author did not write: {}",
            found[0]
        );
        let submitted = notebook
            .submit(&format!(r#"(assert (n:2 :n/a "beside")) {text}"#))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&submitted, Err(Ok(error)) if refused(error)),
            "{text}: {submitted:?}"
        );
        for select in [
            "(select (?n :n/a ?x))",
            "(select (?n :n/b ?x))",
            "(select (?n :n/note {:x ?x}))",
            "(select (?n :n/tag* ?x))",
            "(select (?n :n/went* {:to ?x}))",
        ] {
            assert_eq!(
                rows(&mut notebook, select).await?,
                Vec::<String>::new(),
                "{text}: {select}"
            );
        }
    }
    Ok(())
}

/// A fact written with no subject is of the one entity its relation and
/// value derive, whichever form writes it: a top-level `assert`, an
/// inductive head, a deduced head, and for a command, it on its own, its
/// `assert` and a rule that sends it. (A handler in markup is the same,
/// `it_receives_one_invocation_from_data_a_rule_and_a_handler`,
/// `tests/commands.rs`.)
#[dialog_common::test]
async fn it_derives_one_entity_whichever_form_writes_the_fact() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(r#"(assert (:n/note {:x "v"} :in :memory))"#)
        .await?;
    let notes = "(select (?e :n/note {:x ?x}))";
    // The entity is the one the engine's own formula derives.
    let expected = rows(
        &mut notebook,
        "(select (?e :n/note {:x ?x})
           ({:relation :xyz.n/note :payload {:x ?x}} entity-from ?e))",
    )
    .await?;
    assert_eq!(expected.len(), 1, "{expected:?}");
    assert_eq!(rows(&mut notebook, notes).await?, expected, "assert");
    for (rule, form) in [
        (
            "(induce {:when #{(?n :n/a ?x)} :assert #{(:n/note {:x ?x} :in :memory)}})",
            "an inductive head",
        ),
        (
            "(deduce {:when #{(?n :n/a ?x)} :assert #{(:n/note {:x ?x})}})",
            "a deduced head",
        ),
    ] {
        let mut notebook = self::notebook().await?;
        notebook.submit(rule).await?;
        notebook.submit(r#"(assert (n:1 :n/a "v"))"#).await?;
        assert_eq!(rows(&mut notebook, notes).await?, expected, "{form}");
    }

    let mut heard = Vec::new();
    for (rule, sent) in [
        ("", r#"(:n/go! {:x "v"})"#),
        ("", r#"(assert (:n/go! {:x "v"}))"#),
        (
            "(induce {:when #{(?n :n/a ?x)} :assert #{(:n/go! {:x ?x})}})",
            r#"(assert (n:1 :n/a "v"))"#,
        ),
    ] {
        let mut notebook = self::notebook().await?;
        notebook.submit(rule).await?;
        let (_, said) = notebook.submit(sent).await?;
        assert!(said.is_empty(), "{sent}: {said:?}");
        let went = rows(&mut notebook, "(select (?n :n/went* {:to ?e}))").await?;
        assert_eq!(went.len(), 1, "{sent}: {went:?}");
        heard.push(went);
    }
    assert_eq!(heard[0], heard[1]);
    assert_eq!(heard[0], heard[2]);
    Ok(())
}

/// One command written twice in a submission, on its own and as its
/// `assert`, in either order, is one invocation and one step; a write of
/// a stored fact written twice is two.
#[dialog_common::test]
fn it_counts_a_command_once_however_it_is_written() -> Result<()> {
    let steps = |text: &str| -> Result<usize> {
        let checked = check(&Analyzer::new()?, &format!("{CLAIMS}\n{text}"));
        anyhow::ensure!(checked.refusals().next().is_none(), "{text}");
        Ok(checked.steps().len())
    };
    let none = steps("")?;
    let (bare, assert) = (r#"(:n/go! {:x "v"})"#, r#"(assert (:n/go! {:x "v"}))"#);
    for text in [
        bare.to_string(),
        format!("{bare} {bare}"),
        format!("{bare} {assert}"),
        format!("{assert} {bare}"),
        format!("{assert} {assert} {assert}"),
    ] {
        assert_eq!(steps(&text)? - none, 1, "{text}");
    }
    assert_eq!(steps(&format!(r#"{bare} (:n/go! {{:x "w"}})"#))? - none, 2);
    assert_eq!(
        steps(r#"(assert (n:1 :n/a "x")) (assert (n:1 :n/a "x"))"#)? - none,
        2
    );
    Ok(())
}

/// Of several commands sent to one entity the last is the one that holds,
/// so one written again after another is invoked again, however it is
/// written. A command of the entity its payload derives is one invocation
/// however often it is written in a row, and
/// `it_keeps_the_last_of_several_commands_to_a_derived_entity` has it with
/// another between.
#[dialog_common::test]
async fn it_keeps_the_last_of_several_commands_to_one_entity() -> Result<()> {
    const HEAR: &str =
        "(concept :n/say :the xyz.n/say :as text) (concept :n/heard :the xyz.n/heard :as text)
        (rule (?t :n/say! ?x) @name :n/h (assert (?t :n/heard* ?x)))";
    type Spelled = fn(&str) -> String;
    let spellings: [Spelled; 3] = [
        |text| format!(r#"(assert (t:1 :n/say! "{text}"))"#),
        |text| format!(r#"(assert (t:1 :n/say "{text}" :in :channel))"#),
        |text| format!(r#"(induce {{:assert #{{(t:1 :n/say! "{text}")}}}})"#),
    ];
    for spelled in spellings {
        for (sent, heard) in [
            (&["a", "b", "a"][..], "a"),
            (&["a", "b"], "b"),
            (&["b", "a", "b", "b"], "b"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(HEAR).await?;
            let text: String = sent.iter().map(|text| spelled(text)).collect();
            let (_, said) = notebook.submit(&text).await?;
            assert!(said.is_empty(), "{text}: {said:?}");
            assert_eq!(
                rows(&mut notebook, "(select (?t :n/heard* ?x))").await?,
                [format!(r#"(t:1 :n/heard* "{heard}")"#)],
                "{text}"
            );
        }
    }
    Ok(())
}

/// The entity a command derives from its payload is one an author can write
/// out and invoke another command on. Of several the last still holds, so
/// the first written again after another is invoked again (#1278), and one
/// written twice in a row is one invocation.
#[dialog_common::test]
async fn it_keeps_the_last_of_several_commands_to_a_derived_entity() -> Result<()> {
    const HEAR: &str =
        "(concept :n/say :the xyz.n/say :as text) (concept :n/heard :the xyz.n/heard :as text)
        (concept :n/all :the xyz.n :as {text text})
        (rule (?t :n/say! ?x) @name :n/h (assert (?t :n/heard ?x)))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(HEAR).await?;
    notebook.submit(r#"(:n/say! "a")"#).await?;
    let heard = rows(&mut notebook, "(select (?t :n/heard ?x))").await?;
    let derived = heard
        .first()
        .and_then(|row| row.strip_prefix('(')?.split(' ').next())
        .ok_or_else(|| anyhow::anyhow!("no command was received: {heard:?}"))?;
    // `a` derives the entity, written with no entity and with it written
    // out. `b` is another command to that entity, in each way one writes
    // the attribute: its relation, an `induce`, and a key of a collection
    // over the attributes of its domain.
    let bare = r#"(:n/say! "a")"#.to_string();
    let to = |text: &str| format!(r#"(assert ({derived} :n/say! "{text}"))"#);
    let induced = |text: &str| format!(r#"(induce {{:assert #{{({derived} :n/say! "{text}")}}}})"#);
    let keyed = format!(r#"(assert ({derived} :n/all! {{"say" "b"}}))"#);
    for (invoked, heard, steps) in [
        (vec![bare.clone(), keyed.clone(), bare.clone()], "a", 3),
        (vec![to("a"), keyed.clone(), to("a"), to("a")], "a", 3),
        (vec![to("a"), keyed], "b", 2),
        (vec![to("a"), to("b"), to("a")], "a", 3),
        (vec![bare.clone(), to("b"), bare.clone()], "a", 3),
        (vec![bare.clone(), to("b"), to("a"), bare.clone()], "a", 3),
        (vec![to("a"), induced("b"), bare.clone()], "a", 3),
        (vec![to("a"), to("b"), to("a"), to("b")], "b", 4),
        (vec![to("a"), to("b")], "b", 2),
        (vec![bare.clone(), to("a"), bare.clone()], "a", 1),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(HEAR).await?;
        let text = invoked.join(" ");
        let checked = notebook.check(&text);
        assert_eq!(checked.steps().len(), steps, "{text}");
        let (_, said) = notebook.submit(&text).await?;
        assert!(said.is_empty(), "{text}: {said:?}");
        assert_eq!(
            rows(&mut notebook, "(select (?t :n/heard ?x))").await?,
            [format!(r#"({derived} :n/heard "{heard}")"#)],
            "{text}"
        );
    }
    Ok(())
}

/// Neither the order the facts and premises of a rule are written in, nor
/// what its variables are called, `?invocation` among them, changes the
/// rule it is.
#[dialog_common::test]
fn it_gives_one_rule_whatever_the_order_and_the_names() -> Result<()> {
    for spellings in [
        // Two facts with no subject.
        &[
            "(induce {:when #{(?n :n/a ?x)} :assert #{(:n/note {:x ?x} :in :memory) (:n/copy {:x ?x} :in :memory)}})",
            "(induce {:when #{(?n :n/a ?x)} :assert #{(:n/copy {:x ?x} :in :memory) (:n/note {:x ?x} :in :memory)}})",
            "(induce {:when #{(?invocation :n/a ?invocation-2)}
                      :assert #{(:n/copy {:x ?invocation-2} :in :memory) (:n/note {:x ?invocation-2} :in :memory)}})",
        ][..],
        // What must not hold, before, between and after what must, one
        // form each or together.
        &[
            r#"(induce {:when #{(?n :n/a ?x) (?n :n/b ?y) (unless (?n :n/tag* "s")) (unless (?n :n/tag* "t"))}
                       :assert #{(?n :n/note {:x ?y})}})"#,
            r#"(induce {:when #{(unless (?n :n/tag* "t")) (?n :n/b ?y) (unless (?n :n/tag* "s")) (?n :n/a ?x)}
                       :assert #{(?n :n/note {:x ?y})}})"#,
            r#"(induce {:when #{(unless (?m :n/tag* "s") (?m :n/tag* "t")) (?m :n/a ?q) (?m :n/b ?r)}
                       :assert #{(?m :n/note {:x ?r})}})"#,
        ],
    ] {
        let first = identities(spellings[0])?;
        assert_eq!(first.len(), 1, "{}", spellings[0]);
        for spelling in spellings {
            assert_eq!(identities(spelling)?, first, "{spelling}");
        }
    }
    // A refusal says what is wrong alike, whatever the order.
    for text in [
        r#"(induce {:when #{(?n :n/a ?x)} :assert #{(:n/note {:y ?x} :in :memory) (:n/a "x" :in :memory)}})"#,
        r#"(induce {:when #{(?n :n/a ?x)} :assert #{(:n/a "x" :in :memory) (:n/note {:y ?x} :in :memory)}})"#,
    ] {
        let found = refusals(text)?;
        assert!(
            matches!(found.as_slice(), [error]
                if error.to_string().starts_with("(:n/note {:y ?x}) ")),
            "{text}: {found:?}"
        );
    }
    Ok(())
}

/// `(unless …)` in a core form: a fact it names that holds stops the rule,
/// one of two is enough, and a refusal inside it is said where it is
/// written.
#[dialog_common::test]
async fn it_reads_what_must_not_hold_among_the_premises() -> Result<()> {
    let mut notebook = notebook().await?;
    notebook
        .submit(
            r#"(deduce {:when   #{(?n :n/a ?x) (unless (?n :n/tag* "s") (?n :n/tag* "t"))}
                       :assert #{(?n :n/b ?x)}})
               (assert (n:1 :n/a "one"))
               (assert (n:2 :n/a "two")) (assert (n:2 :n/tag* "s"))
               (assert (n:3 :n/a "three")) (assert (n:3 :n/tag* "t"))"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?n :n/b ?x))").await?,
        [r#"(n:1 :n/b "one")"#]
    );

    let text = "(induce {:when #{(?n :n/a ?x) (unless (?n :n/none _))} :assert #{(?n :n/b ?x)}})";
    let checked = check(&Analyzer::new()?, &format!("{CLAIMS}\n{text}"));
    let refused: Vec<_> = checked
        .refusals()
        .map(|diagnostic| (diagnostic.path.clone(), diagnostic.refusal.clone()))
        .collect();
    let [(path, Some(Error::Undeclared(name)))] = refused.as_slice() else {
        panic!("{refused:?}");
    };
    assert_eq!(name, ":n/none");
    // The negated premise's relation, inside the `(unless …)`.
    assert_eq!(
        path[1..],
        [
            Segment::Term("when".into()),
            Segment::Value(1),
            Segment::Item(0),
            Segment::Item(0),
        ]
    );
    Ok(())
}

/// A rule of many `(unless …)` is checked in a time linear in how many:
/// eight times as many take nearer eight times as long than the sixty-four
/// a pass over all of them for each of them takes.
///
/// Native only: it reads the clock, which a browser's worker answers
/// coarsely. The web run of `it_reads_what_must_not_hold_among_the_premises`
/// covers what such a rule means there.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn it_checks_a_rule_of_many_unless_in_linear_time() -> Result<()> {
    let checked = |count: usize| -> Result<std::time::Duration> {
        let unless: String = (0..count)
            .map(|at| format!("(unless (?n :n/tag* \"t{at}\")) "))
            .collect();
        let text = format!("{CLAIMS} (rule (deduce (?n :n/b ?x)) (?n :n/a ?x) {unless})");
        let mut least = std::time::Duration::MAX;
        for _ in 0..5 {
            let analyzer = Analyzer::new()?;
            let start = dialog_common::time::Instant::now();
            let checked = check(&analyzer, &text);
            least = least.min(start.elapsed());
            anyhow::ensure!(checked.refusals().next().is_none(), "{count} refused");
        }
        Ok(least)
    };
    let (few, many) = (checked(50)?, checked(400)?);
    assert!(many < few * 24, "50 in {few:?}, 400 in {many:?}");
    Ok(())
}
