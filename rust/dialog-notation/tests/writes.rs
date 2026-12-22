//! What a write is checked by: an attribute beside its facts that nothing
//! reads is refused (#1230), and a value read of a concept is written as
//! the type the concept's body gives it (#1165).

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
    (claim (:a/title text) :xyz.a/title)
    (claim (:a/make {:n text}) :xyz.a/make)
    (claim (:c/v* integer) :xyz.c/v)
    (claim (:c/n natural) :xyz.c/n)
    (claim (:c/t text) :xyz.c/t)
    (claim (:c/f float32) :xyz.c/f)
    (claim (:out/integer* integer) :xyz.out/integer)
    (claim (:out/text* text) :xyz.out/text)
    (claim (:out/yes boolean) :xyz.out/yes)
    (assert (c:1 :c/v* 3))
    (assert (c:1 :c/v* 5))
    (assert (c:1 :c/n 4))
    (assert (c:1 :c/t "t"))
    (assert (c:1 :c/f 0.1))"#;

const TITLES: &str = "(select (?t :a/title ?x))";
const INTEGERS: &str = "(select (?t :out/integer* ?v))";

/// The error `text` is refused with at the check, by a fresh analyzer
/// that read `CLAIMS`.
fn refused(text: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?;
    check(&mut analyzer, CLAIMS);
    let checked = check(&mut analyzer, text);
    Ok(checked
        .refusals()
        .next()
        .and_then(|refused| refused.refusal.clone()))
}

/// The entities of the rules `text` compiles to.
fn rules(text: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    check(&mut analyzer, CLAIMS);
    let checked = check(&mut analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{}", refused.message);
    }
    let mut rules: Vec<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    rules.sort();
    Ok(rules)
}

/// Every form that writes once refuses an attribute beside its facts,
/// `Error::Unread` naming each, whatever order they are written in, and
/// the document it is in writes nothing.
#[dialog_common::test]
async fn it_refuses_an_attribute_beside_a_write_that_nothing_reads() -> Result<()> {
    let fact = r#"(z:4 :a/title "four")"#;
    for (form, attributes) in [
        (format!("(assert {fact} :in :session)"), &["`:in`"][..]),
        (format!("(retract {fact} :in :session)"), &["`:in`"]),
        ("(retract (z:4 :a/title _) :in :session)".into(), &["`:in`"]),
        (format!("(assert* [{fact}] :in :session)"), &["`:in`"]),
        (format!("(retract* [{fact}] :in :session)"), &["`:in`"]),
        (
            r#"(assert (:a/make! {:n "x"}) :in :session)"#.into(),
            &["`:in`"],
        ),
        (format!("(assert {fact} :name :a/four)"), &["`:name`"]),
        (format!("(assert {fact} :foo 1)"), &["`:foo`"]),
        (
            format!("(induce {{:assert #{{{fact}}} :in :session}})"),
            &["`:in`"],
        ),
        (
            format!("(induce {{:retract #{{{fact}}} :in :session}})"),
            &["`:in`"],
        ),
        (
            format!("(assert {fact} :in :session :foo 1)"),
            &["`:foo`", "`:in`"],
        ),
        (
            format!("(assert {fact} :foo 1 :in :session)"),
            &["`:foo`", "`:in`"],
        ),
    ] {
        let error = refused(&form)?;
        assert!(
            matches!(&error, Some(Error::Unread(named)) if named == attributes),
            "{form}: {error:?}"
        );
    }

    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(r#"(assert (z:1 :a/title "one"))"#).await?;
    let before = notebook.branch.revision();
    for form in [
        r#"(assert (z:2 :a/title "two")) (assert (z:4 :a/title "four") :in :session)"#,
        r#"(assert (z:2 :a/title "two")) (retract (z:1 :a/title "one") :in :session)"#,
    ] {
        let error = notebook.submit(form).await.expect_err("nothing reads it");
        assert!(
            matches!(error.downcast_ref::<Error>(), Some(Error::Unread(_))),
            "{form}: {error:?}"
        );
    }
    assert_eq!(notebook.branch.revision(), before, "nothing is written");
    assert_eq!(
        notebook.submit(TITLES).await?.0,
        vec![r#"(z:1 :a/title "one")"#]
    );
    Ok(())
}

/// What is read stays accepted: a layer inside the fact, and a comment on
/// a write or the `:description` it is another spelling of.
#[dialog_common::test]
async fn it_takes_a_layer_inside_the_fact_and_a_description_of_a_write() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let before = notebook.branch.revision();
    notebook
        .submit(r#"(assert (z:1 :a/title "one" :in :session))"#)
        .await?;
    assert_eq!(
        notebook.branch.revision(),
        before,
        "a session fact is not in the branch's history"
    );
    notebook
        .submit("; the second\n(assert (z:2 :a/title \"two\"))")
        .await?;
    notebook
        .submit(r#"(assert (z:3 :a/title "three") :description "the third")"#)
        .await?;
    assert_eq!(
        notebook
            .submit("(select (?t :a/title ?x :in :session))")
            .await?
            .0
            .len(),
        1,
        "the fact is in the layer written inside it"
    );
    assert_eq!(
        notebook.submit(TITLES).await?.0,
        vec![r#"(z:2 :a/title "two")"#, r#"(z:3 :a/title "three")"#,]
    );
    Ok(())
}

/// A rule writes the value a concept's read binds, whatever its body
/// binds it by, and wherever in the document the concept is written.
#[dialog_common::test]
async fn it_writes_what_a_concepts_read_binds() -> Result<()> {
    let write = "(deduce (?t :out/integer* ?v) (?t :k/w ?v))";
    for (concepts, expected) in [
        ("(concept (?x :k/w ?v) (?x :c/v* (max ?v)))", 5),
        ("(concept (?x :k/w ?v) (?x :c/v* (count ?v)))", 2),
        ("(concept (?x :k/w ?v) (?x :c/n ?v))", 4),
        (
            "(concept (?x :k/w ?v) (?x :c/n ?n) ({:of ?n :with 1} math/sum ?v))",
            5,
        ),
        (
            "(concept (?x :k/w ?v) (?x :k/first ?v)) (concept (?x :k/first ?v) (?x :c/v* (min ?v)))",
            3,
        ),
    ] {
        for text in [format!("{concepts} {write}"), format!("{write} {concepts}")] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook
                .submit(&text)
                .await
                .map_err(|error| error.context(text.clone()))?;
            assert_eq!(
                notebook.submit(INTEGERS).await?.0,
                vec![format!("(c:1 :out/integer* {expected})")],
                "{text}"
            );
        }
    }

    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(claim (:c/at entity) :xyz.c/at)
             (concept (?x :k/w ?v) (?x :c/v* (max ?v)))
             (effect (?x :c/at ?y) :name :app.c/copy
               (?y :k/w ?v)
               (assert (?x :out/integer* ?v)))",
        )
        .await?;
    notebook.submit("(assert (c:9 :c/at c:1))").await?;
    assert_eq!(
        notebook.submit(INTEGERS).await?.0,
        vec!["(c:9 :out/integer* 5)"],
        "an effect writes it too"
    );
    Ok(())
}

/// A value the claim takes none of is refused still, `Error::Mistyped`,
/// naming the type the concept reads and not `{}`.
#[dialog_common::test]
async fn it_refuses_a_concepts_value_of_another_type() -> Result<()> {
    for (concept, write, bound) in [
        (
            "(concept (?x :k/w ?v) (?x :c/v* (max ?v)))",
            "(deduce (?t :out/text* ?v) (?t :k/w ?v))",
            "integer",
        ),
        (
            "(concept (?x :k/w ?v) (?x :c/t ?v))",
            "(deduce (?t :out/integer* ?v) (?t :k/w ?v))",
            "text",
        ),
        (
            "(concept (?x :k/w ?x) (?x :c/t _))",
            "(deduce (?t :out/text* ?v) (?t :k/w ?v))",
            "entity",
        ),
    ] {
        for text in [format!("{concept} {write}"), format!("{write} {concept}")] {
            let error = refused(&text)?;
            assert!(
                matches!(&error, Some(Error::Mistyped(mistyped)) if mistyped.bound == bound),
                "{text}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A concept two definitions give values of two types is written into a
/// claim of either, each value where it fits, whichever definition is
/// written first, in one document or two.
#[dialog_common::test]
async fn it_types_a_concept_of_two_types_the_same_in_any_order() -> Result<()> {
    let integer = "(concept (?x :k/w* ?v) (?x :c/v* ?v))";
    let text = "(concept (?x :k/w* ?v) (?x :c/t ?v))";
    let writes = "(deduce (?t :out/integer* ?v) (?t :k/w* ?v))
                  (deduce (?t :out/text* ?v) (?t :k/w* ?v))";
    let mut installed = Vec::new();
    for documents in [
        vec![format!("{integer} {text} {writes}")],
        vec![format!("{text} {integer} {writes}")],
        vec![format!("{writes} {text} {integer}")],
        vec![integer.to_string(), text.to_string(), writes.to_string()],
        vec![text.to_string(), integer.to_string(), writes.to_string()],
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        for document in &documents {
            notebook.submit(document).await?;
        }
        assert_eq!(
            notebook.submit(INTEGERS).await?.0,
            vec!["(c:1 :out/integer* 3)", "(c:1 :out/integer* 5)"],
            "{documents:?}"
        );
        assert_eq!(
            notebook.submit("(select (?t :out/text* ?v))").await?.0,
            vec![r#"(c:1 :out/text* "t")"#],
            "{documents:?}"
        );
        if documents.len() == 1 {
            installed.push(rules(&documents[0])?);
        }
    }
    assert!(
        installed.windows(2).all(|pair| pair[0] == pair[1]),
        "{installed:?}"
    );
    Ok(())
}

/// A rule that reads a concept's value whole is the rule an earlier
/// release installed: these are the entities it had before #1165 was
/// fixed.
#[dialog_common::test]
fn it_keeps_the_identity_of_a_rule_that_reads_a_concepts_value() -> Result<()> {
    assert_eq!(
        rules(
            "(concept (?x :k/w ?v) (?x :c/v* (max ?v)))
             (deduce (?t :out/yes true) (?t :k/w ?v) (?v > 1))
             (concept (?x :k/f ?v) (?x :c/f ?v))
             (deduce (?t :out/yes true) (?t :k/f ?v))"
        )?,
        vec![
            "rule:9aDaqUo6ocSWjDXKWxQvpUa2Toqo9oiRh2CW5M3Q1P2t",
            "rule:A55tEcChuBfH7srqYwsM1qpvhs5FPMCjvkLShEyCstAS",
            "rule:CPcgb6Knuksqs6GLVsJzBgpPRFPL2WGrDJLmTsVC97YP",
            "rule:D5Ja5bCfiK3rJvXRytHhJoMkZdu8e9juim8xBN3sGmvx",
        ],
    );
    Ok(())
}

/// A `float32` read through a concept is compared with a number written
/// out as one read through its claim is: `0.1` is the float nearest it.
#[dialog_common::test]
async fn it_compares_a_concepts_float_as_its_claims() -> Result<()> {
    let concept = "(concept (?x :k/f ?v) (?x :c/f ?v))";
    for (read, found) in [
        ("(?t :c/f ?v) (?v > 0.1)", false),
        ("(?t :k/f ?v) (?v > 0.1)", false),
        ("(?t :c/f ?v) (?v = 0.1)", true),
        ("(?t :k/f ?v) (?v = 0.1)", true),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&format!("{concept} (deduce (?t :out/yes true) {read})"))
            .await?;
        assert_eq!(
            !notebook
                .submit("(select (?t :out/yes ?v))")
                .await?
                .0
                .is_empty(),
            found,
            "{read}"
        );
    }
    Ok(())
}

/// A peer's definition of the concept, of a value the accepted write
/// takes none of, arrives as a peer's data does: the write concludes what
/// fits, before and after, and unrelated reads answer as they did.
async fn writes_beside_a_peers_definition<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept (?x :k/w* ?v) (?x :c/v* ?v))
             (deduce (?t :out/integer* ?v) (?t :k/w* ?v))",
        )
        .await?;
    let expected = vec!["(c:1 :out/integer* 3)", "(c:1 :out/integer* 5)"];
    assert_eq!(notebook.submit(INTEGERS).await?.0, expected);

    let mut theirs = Analyzer::new()?;
    check(&mut theirs, CLAIMS);
    let checked = check(&mut theirs, "(concept (?x :k/w* ?v) (?x :c/t ?v))");
    let mut changes = Changes::new();
    for step in checked.steps() {
        if let Step::Deduce(rule) = step {
            (**rule).clone().assert(&mut changes);
        }
    }
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;

    assert_eq!(
        notebook.submit("(select (?t :k/w* ?v))").await?.0,
        vec![r#"(c:1 :k/w* "t")"#, "(c:1 :k/w* 3)", "(c:1 :k/w* 5)"],
        "the peer's definition answers"
    );
    assert_eq!(notebook.submit(INTEGERS).await?.0, expected);
    assert_eq!(
        notebook.submit("(select (?t :c/n ?v))").await?.0,
        vec!["(c:1 :c/n 4)"]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_writes_beside_a_peers_definition_on_a_volatile_branch() -> Result<()> {
    writes_beside_a_peers_definition(Notebook::open().await?).await
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_beside_a_peers_definition_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    writes_beside_a_peers_definition(Notebook::on(operator, branch)?).await
}
