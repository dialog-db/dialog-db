//! What a write is checked by: an attribute beside its facts that nothing
//! reads is refused (#1230), and a value read of a concept is written as
//! the type the concept's body gives it (#1165).

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Error, Step, check};
use dialog_query::{DeductiveRule, InductiveRule};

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
        (
            format!("(assert {fact} :description 5)"),
            &["`:description`"],
        ),
        (
            format!("(retract {fact} :description 5)"),
            &["`:description`"],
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

/// Every order of `parts`, each as one document.
fn orders(parts: &[&str]) -> Vec<String> {
    let mut orders: Vec<Vec<&str>> = vec![Vec::new()];
    for part in parts {
        orders = orders
            .into_iter()
            .flat_map(|order| {
                (0..=order.len()).map(move |at| {
                    let mut order = order.clone();
                    order.insert(at, part);
                    order
                })
            })
            .collect();
    }
    orders.into_iter().map(|order| order.join(" ")).collect()
}

const LISTINGS: &str = r#"
    (claim (:c/s [:done :todo]) :xyz.c/s)
    (claim (:c/again [:todo :done]) :xyz.c/again)
    (claim (:c/done [:done]) :xyz.c/done)
    (claim (:c/wide [:done :huge]) :xyz.c/wide)
    (claim (:out/s* [:done :todo]) :xyz.out/s)
    (assert (c:1 :c/s :done))
    (assert (c:1 :c/again :todo))
    (assert (c:1 :c/done :done))
    (assert (c:1 :c/wide :huge))"#;

/// A case of a listing read through a concept, or a chain of them, is a
/// record's member and what a rule writes, in every order of the forms.
#[dialog_common::test]
async fn it_reads_a_listed_case_through_a_concept() -> Result<()> {
    let concept = "(concept (?x :k/w ?v) (?x :c/s ?v))";
    let chain = "(concept (?x :k/c ?v) (?x :k/w ?v))";
    let member = "(concept (?x :k/r {:a ?v}) (?x :k/w ?v))";
    let record = "(select (?t :k/r ?v))";
    let written = "(select (?t :out/s* ?v))";
    for (parts, read, expected) in [
        (vec![concept, member], record, vec!["(c:1 :k/r {:a :done})"]),
        (
            vec![concept, chain, "(concept (?x :k/r {:a ?v}) (?x :k/c ?v))"],
            record,
            vec!["(c:1 :k/r {:a :done})"],
        ),
        (
            vec![concept, "(deduce (?t :out/s* ?v) (?t :k/w ?v))"],
            written,
            vec!["(c:1 :out/s* :done)"],
        ),
        (
            vec![concept, chain, "(deduce (?t :out/s* ?v) (?t :k/c ?v))"],
            written,
            vec!["(c:1 :out/s* :done)"],
        ),
        (
            vec![
                concept,
                member,
                "(deduce (?t :out/s* ?v) (?t :k/r {:a ?v}))",
            ],
            written,
            vec!["(c:1 :out/s* :done)"],
        ),
        // Two definitions list the cases they list between them, whatever
        // order each listing is written in.
        (
            vec![
                "(concept (?x :k/w* ?v) (?x :c/s ?v))",
                "(concept (?x :k/w* ?v) (?x :c/again ?v))",
                "(concept (?x :k/w* ?v) (?x :c/done ?v))",
                "(deduce (?t :out/s* ?v) (?t :k/w* ?v))",
            ],
            written,
            vec!["(c:1 :out/s* :done)", "(c:1 :out/s* :todo)"],
        ),
    ] {
        for text in orders(&parts) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTINGS).await?;
            notebook
                .submit(&text)
                .await
                .map_err(|error| error.context(text.clone()))?;
            assert_eq!(notebook.submit(read).await?.0, expected, "{text}");
        }
    }
    Ok(())
}

/// A case the claim need not list is refused still, `Error::Unlisted`,
/// read through one definition or a second.
#[dialog_common::test]
async fn it_refuses_a_case_a_concept_need_not_list() -> Result<()> {
    let write = "(deduce (?t :out/s* ?v) (?t :k/w* ?v))";
    let wide = "(concept (?x :k/w* ?v) (?x :c/wide ?v))";
    for (parts, bound) in [
        (vec![wide, write], "[:done :huge]"),
        (
            vec!["(concept (?x :k/w* ?v) (?x :c/s ?v))", wide, write],
            "[:done :huge :todo]",
        ),
    ] {
        for text in orders(&parts) {
            let error = refused(&format!("{LISTINGS} {text}"))?;
            assert!(
                matches!(&error, Some(Error::Unlisted(unlisted)) if unlisted.bound == bound),
                "{text}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A number tied to a variable a concept and a claim read as two number
/// types is refused, `Error::Unsupported`, as one two claims read is. Each
/// read in a variable of its own, tied to the number, says the same.
#[dialog_common::test]
async fn it_refuses_a_number_tied_to_reads_of_two_number_types() -> Result<()> {
    let concept = "(concept (?x :k/w ?v) (?x :c/n ?v))";
    let claims = "(claim (:c/i integer) :xyz.c/i) (assert (c:1 :c/i 4))";
    for read in [":k/w", ":c/n"] {
        let rule = format!("(deduce (?t :out/yes true) (?t {read} ?v) (?t :c/i ?v) (?v = 4))");
        for text in orders(&[concept, &rule]) {
            let error = refused(&format!("{claims} {text}"))?;
            assert!(
                matches!(error, Some(Error::Unsupported(_))),
                "{text}: {error:?}"
            );
        }
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(claims).await?;
    notebook
        .submit(&format!(
            "{concept}
             (deduce (?t :out/yes true) (?t :k/w ?v) (?t :c/i ?w) (?v = 4) (?w = 4))"
        ))
        .await?;
    assert_eq!(notebook.submit(YES).await?.0, vec!["(c:1 :out/yes true)"]);
    Ok(())
}

const YES: &str = "(select (?t :out/yes ?v))";

// The rules the documents of `MOVED` were stored as before #1239, each its
// entity and its `dialog.rule/source` in hexadecimal.
const OLD_COMPARISON: (&str, &str) = (
    "rule:F4opEcWivF9WBDdJsssCpdMpugoPvHaJQHpHCRHhf2Ed",
    "a26472756c65a2647768656e82a2657768657265a2626973a1613fa1646e616d65627e31\
     626f66a1613fa2646e616d65627e306474797065a16474797065a166656e74697479a066\
     617373657274a263746865a16773796d626f6c3a6b636f6e636570742e6b2f666b636172\
     64696e616c697479636f6e65a2657768657265a2626f66a1613fa1646e616d65627e3164\
     77697468a166666c6f61743afb3fb999999999999a66617373657274613e666465647563\
     6581a3626973a168626f6f6c65616e3af5626f66a1613fa1646e616d65627e3069617474\
     726962757465a262617368626f6f6c65616e3a637468656b78797a2e6f75742f79657366\
     666f726d617406",
);
const OLD_MEMBER: (&str, &str) = (
    "rule:5VbogM5KGGjYaXLKucN64F3evYpfmCJ1QdXgAA87h8dV",
    "a26472756c65a2647768656e81a2657768657265a2626973a1656d61746368a2632e2e2e\
     a1613fa0636d61708182a165746578743a616da1613fa0626f66a1613fa2646e616d6562\
     7e306474797065a16474797065a166656e74697479a066617373657274a263746865a167\
     73796d626f6c3a6b636f6e636570742e6b2f726b63617264696e616c697479636f6e6566\
     64656475636581a3626973a168626f6f6c65616e3af5626f66a1613fa1646e616d65627e\
     3069617474726962757465a262617368626f6f6c65616e3a637468656b78797a2e6f7574\
     2f79657366666f726d617406",
);
const OLD_RECORD: (&str, &str) = (
    "rule:AGSzSAYYeSvT86qzpySsebn55VK7p3HWTita6kb5nzhz",
    "a26472756c65a2647768656e81a2657768657265a2626973a1613fa1646e616d65627e31\
     626f66a1613fa2646e616d65627e306474797065a16474797065a166656e74697479a066\
     617373657274a263746865a16773796d626f6c3a6b636f6e636570742e6b2f666b636172\
     64696e616c697479636f6e656664656475636581a3626973a1656d61746368a1636d6170\
     8182a165746578743a616da1613fa1646e616d65627e31626f66a1613fa1646e616d6562\
     7e3069617474726962757465a1637468656b636f6e636570742e6b2f7266666f726d6174\
     06",
);
const OLD_EFFECT: (&str, &str) = (
    "rule:8s7HwEudZGJqAFy3AEx4xWLDjeVhSzSeHEkbggnn5TW1",
    "a26472756c65a4646e616d65656170702f65647768656e81a2657768657265a362696ea1\
     67656e746974793a676d656d6f72793a626973a1656d61746368a2632e2e2ea1613fa063\
     6d61708182a165746578743a616da1613fa0626f66a1613fa2646e616d65627e30647479\
     7065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f\
     6c3a6b636f6e636570742e6b2f726b63617264696e616c697479636f6e6566696e647563\
     65a16661737365727481a3626973a168626f6f6c65616e3af5626f66a1613fa1646e616d\
     65627e3069617474726962757465a362617368626f6f6c65616e3a62696ea167656e7469\
     74793a676d656d6f72793a637468656b78797a2e6f75742f79657367747269676765726b\
     636f6e636570742e6b2f7266666f726d617406",
);

fn bytes(hexadecimal: &str) -> Result<Vec<u8>> {
    (0..hexadecimal.len())
        .step_by(2)
        .map(|at| Ok(u8::from_str_radix(&hexadecimal[at..at + 2], 16)?))
        .collect()
}

/// A rule whose identity #1239 moves: what an earlier release stored, the
/// document that installs it, and what it answers.
struct Moved {
    /// The entity and the source it was stored as.
    stored: (&'static str, &'static str),
    /// The index it is found by, and what it is under there: what it
    /// concludes.
    index: &'static str,
    /// The concepts it reads, whose own rules keep their entities.
    concepts: &'static str,
    /// The form that installs it.
    rule: &'static str,
    /// What reads its answers.
    read: &'static str,
    /// Whether the rule installed now answers as the stored one did.
    alike: bool,
}

const MOVED: [Moved; 4] = [
    Moved {
        stored: OLD_COMPARISON,
        index: "(select (?r :rule/derives* on:xyz.out/yes))",
        concepts: "(concept (?x :k/f ?v) (?x :c/f ?v))",
        rule: "(deduce (?t :out/yes true) (?t :k/f ?v) (?v > 0.1))",
        read: YES,
        alike: false,
    },
    Moved {
        stored: OLD_MEMBER,
        index: "(select (?r :rule/derives* on:xyz.out/yes))",
        concepts: "(concept (?x :k/f ?v) (?x :c/t ?v))
                   (concept (?t :k/r {:m ?v}) (?t :k/f ?v))",
        rule: "(deduce (?t :out/yes true) (?t :k/r {:m ?v}))",
        read: YES,
        alike: true,
    },
    Moved {
        stored: OLD_RECORD,
        index: "(select (?r :rule/derives* on:concept.k/r))",
        concepts: "(concept (?x :k/f ?v) (?x :c/f ?v))",
        rule: "(concept (?t :k/r {:m ?v}) (?t :k/f ?v))",
        read: "(claim (:r/r any) :concept.k/r) (select (?t :r/r _))",
        alike: true,
    },
    Moved {
        stored: OLD_EFFECT,
        index: "(select (?r :rule/induces* on:xyz.out/yes))",
        concepts: "(concept (?x :k/f ?v) (?x :c/t ?v))
                   (concept (?t :k/r {:m ?v}) (?t :k/f ?v))",
        rule: "(effect (?t :k/r {:m ?v}) :name :app/e (assert (?t :out/yes true)))",
        read: YES,
        alike: true,
    },
];

/// The subjects `read` finds, one a row, after a `c:<n>` of a text and of
/// a float is written.
async fn found<E: Writer>(notebook: &mut Notebook<E>, n: u8, read: &str) -> Result<Vec<String>> {
    notebook
        .submit(&format!(
            "(assert (c:{n} :c/t \"t\")) (assert (c:{n} :c/f 0.1))"
        ))
        .await?;
    let rows = notebook.submit(read).await?.0;
    Ok(rows
        .iter()
        .filter_map(|row| row.trim_start_matches('(').split(' ').next())
        .map(str::to_string)
        .collect())
}

/// A rule stored as an earlier release stored it, arrived as a peer's data
/// does, answers. Its document installed again installs a rule of another
/// entity beside it, both held and no answer there twice, and the stored
/// one answers until it is retracted by its entity, which is found by what
/// it concludes.
async fn installs_beside_a_stored_rule<E: Writer>(
    mut notebook: Notebook<E>,
    moved: &Moved,
) -> Result<()> {
    let (entity, source) = moved.stored;
    let expected = |last: u8| -> Vec<String> { (1..=last).map(|n| format!("c:{n}")).collect() };
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(claim (:rule/derives* any) :dialog.rule/derives)
             (claim (:rule/induces* any) :dialog.rule/induces)",
        )
        .await?;
    notebook.submit(moved.concepts).await?;
    let source = bytes(source)?;
    let mut changes = Changes::new();
    let decoded = match moved.index.contains("induces") {
        true => {
            let rule = InductiveRule::decode(&source).map_err(anyhow::Error::msg)?;
            let this = rule.this();
            rule.assert(&mut changes);
            this
        }
        false => {
            let rule = DeductiveRule::decode(&source).map_err(anyhow::Error::msg)?;
            let this = rule.this();
            rule.assert(&mut changes);
            this
        }
    };
    assert_eq!(decoded.to_string(), entity);
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let held = notebook.submit(moved.index).await?.0;
    assert!(held.len() == 1 && held[0].contains(entity), "{held:?}");
    assert_eq!(
        found(&mut notebook, 2, moved.read).await?,
        expected(2),
        "{}: the stored rule",
        moved.rule
    );

    notebook
        .submit(&format!("{} {}", moved.concepts, moved.rule))
        .await?;
    let held = notebook.submit(moved.index).await?.0;
    assert_eq!(held.len(), 2, "{}: {held:?}", moved.rule);
    assert_eq!(
        held.iter().filter(|row| row.contains(entity)).count(),
        1,
        "{held:?}"
    );
    assert_eq!(
        found(&mut notebook, 3, moved.read).await?,
        expected(3),
        "{}: both rules",
        moved.rule
    );

    notebook.submit(&format!("(retract {entity})")).await?;
    let held = notebook.submit(moved.index).await?.0;
    assert!(held.len() == 1 && !held[0].contains(entity), "{held:?}");
    assert_eq!(
        found(&mut notebook, 4, moved.read).await?,
        if moved.alike { expected(4) } else { Vec::new() },
        "{}: the new rule",
        moved.rule
    );
    Ok(())
}

#[dialog_common::test]
async fn it_installs_a_rule_beside_a_stored_one_on_a_volatile_branch() -> Result<()> {
    for moved in &MOVED {
        installs_beside_a_stored_rule(Notebook::open().await?, moved).await?;
    }
    Ok(())
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_a_rule_beside_a_stored_one_on_a_filesystem_branch() -> Result<()> {
    for moved in &MOVED {
        let root = tempfile::tempdir()?;
        let (operator, branch) = filesystem::branch(root.path()).await?;
        installs_beside_a_stored_rule(Notebook::on(operator, branch)?, moved).await?;
    }
    Ok(())
}
