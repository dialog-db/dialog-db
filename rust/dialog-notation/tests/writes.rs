//! What a write is checked by: an attribute beside its facts that nothing
//! reads is refused (#1230), and a value read of a concept is judged by the
//! claim written for the concept, and as `any` where none is (#1165, #1295):
//! what its definitions bind it to is only warned of.

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Checked, Diagnostic, Error, Severity, Step};

#[path = "support/driven.rs"]
mod driven;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
    (concept :a/title :the xyz.a/title :as text)
    (concept :a/make :the xyz.a/make :as {:n text})
    (concept :c/v :the xyz.c/v :as integer)
    (concept :c/n :the xyz.c/n :as natural)
    (concept :c/t :the xyz.c/t :as text)
    (concept :c/f :the xyz.c/f :as float)
    (concept :out/integer :the xyz.out/integer :as integer)
    (concept :out/text :the xyz.out/text :as text)
    (concept :out/yes :the xyz.out/yes :as boolean)
    (assert (c:1 :c/v* 3))
    (assert (c:1 :c/v* 5))
    (assert (c:1 :c/n 4))
    (assert (c:1 :c/t "t"))
    (assert (c:1 :c/f 0.1))"#;

/// Claims of concepts that hold many values, of `any`: their names have a
/// `*`, so none is written in full.
const MANY: &str = "(concept :k/w :the xyz.k/w :as any) (concept :k/r :the xyz.k/r :as {:a any})
    (concept :k/z :the xyz.k/z :as any)";

const TITLES: &str = "(select (?t :a/title ?x))";
const INTEGERS: &str = "(select (?t :out/integer* ?v))";

/// The error `text` is refused with at the check, by a fresh analyzer
/// that read `CLAIMS` and draws pages.
fn refused(text: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    analyzer.applied(&check(&analyzer, CLAIMS));
    let checked = check(&analyzer, text);
    Ok(checked
        .refusals()
        .next()
        .and_then(|refused| refused.refusal.clone()))
}

/// The type a warning among `diagnostics` says the definitions known bind a
/// value written as, where the claim written takes none of it.
fn warned(diagnostics: &[Diagnostic]) -> Option<String> {
    diagnostics.iter().find_map(|said| {
        let (_, bound) = said.message.split_once("known here bind as ")?;
        let (bound, _) = bound.split_once(", where its concept takes ")?;
        assert_eq!(said.severity(), Severity::Warning);
        Some(bound.to_string())
    })
}

/// The entities of the rules `text` compiles to.
fn rules(text: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&check(&analyzer, CLAIMS));
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{}", refused.message);
    }
    let mut rules: Vec<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    rules.sort();
    Ok(rules)
}

/// Every form that makes a rule refuses an attribute beside its facts that
/// nothing reads, `Error::Unread` naming each, whatever order they are
/// written in: `:in` would read as the layer the rule writes into, and it
/// writes into the primary. `:on`, a `deduce`'s `:name` and a
/// `:description` that is text are read.
#[dialog_common::test]
async fn it_refuses_an_attribute_on_a_rule_that_nothing_reads() -> Result<()> {
    let form = |at: usize, attributes: &str| match at {
        0 => format!(
            "(induce {{:when #{{(?t :a/title ?x)}} :assert #{{(?t :out/text* ?x)}} {attributes}}})"
        ),
        1 => format!(
            "(rule (?t :a/title ?x) @name :a/copy {attributes} (assert (?t :out/text* ?x)))"
        ),
        2 => format!("(rule (deduce (?t :out/text* ?x)) {attributes} (?t :a/title ?x))"),
        3 => format!(
            "(deduce {{:when #{{(?t :a/title ?x)}} :assert #{{(?t :out/text* ?x)}} {attributes}}})"
        ),
        4 => format!("(rule (deduce (?t :app.k/copy ?x)) {attributes} (?t :a/title ?x))"),
        5 => format!("(rule (deduce (?t :app.k/copy {{:x ?x}})) {attributes} (?t :a/title ?x))"),
        6 => format!(
            "(deduce {{{attributes} :when #{{(?t :a/title ?x)}} :assert #{{(?t :out/text* ?x)}}}})"
        ),
        _ => format!("(view/html (?t :k/page ?h) {attributes} (?t :a/title ?x) (?h = [:p ?x]))"),
    };
    for at in 0..8 {
        for (attributes, named) in [
            (":in :session", &["`:in`"][..]),
            (":foo 1", &["`:foo`"]),
            (":description 5", &["`:description`"]),
            (":in :session :foo 1", &["`:foo`", "`:in`"]),
            (":foo 1 :in :session", &["`:foo`", "`:in`"]),
            (r#":description "said" :in :session"#, &["`:in`"]),
            (r#":in :session :description "said""#, &["`:in`"]),
        ] {
            let form = form(at, attributes);
            let error = refused(&form)?;
            assert!(
                matches!(&error, Some(Error::Unread(unread)) if unread == named),
                "{form}: {error:?}"
            );
        }
        for attributes in ["", r#":description "said""#] {
            let form = form(at, attributes);
            let error = refused(&form)?;
            assert!(error.is_none(), "{form}: {error:?}");
        }
    }
    let on = form(0, ":on :a/title");
    let error = refused(&on)?;
    assert!(error.is_none(), "{on}: {error:?}");
    // A rule's name is said of it, `@name`, and is no part of any.
    for at in [0, 2, 3, 6] {
        for name in [":a/copy", "5", r#""n""#, "_"] {
            let form = form(at, &format!(":name {name}"));
            let error = refused(&form)?;
            assert!(
                matches!(&error, Some(Error::NameWithin(said)) if said == name),
                "{form}: {error:?}"
            );
        }
    }

    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let before = notebook.branch.revision();
    for at in 0..8 {
        let document = format!(
            r#"(assert (z:2 :a/title "two")) {}"#,
            form(at, ":in :session")
        );
        let error = notebook
            .submit(&document)
            .await
            .expect_err("nothing reads it");
        assert!(
            matches!(error.downcast_ref::<Error>(), Some(Error::Unread(_))),
            "{document}: {error:?}"
        );
    }
    assert_eq!(notebook.branch.revision(), before, "nothing is written");
    Ok(())
}

/// A rule about syntax is written as a `deduce`, and is held to the same: it
/// takes a description, and an attribute nothing reads refuses it, a name
/// among its keys too: that is said of it, `@name`.
#[dialog_common::test]
async fn it_refuses_an_attribute_on_a_rule_about_syntax_that_nothing_reads() -> Result<()> {
    let form = |attributes: &str| {
        format!(
            "(deduce {{:when #{{(?form :syntax-form `(demo/copied ?t))}}
               :assert #{{(?form :syntax-expansion* `(assert (?t :out/text* \"copied\")))}} {attributes}}})"
        )
    };
    let read = async |text: &str| -> Result<Option<Error>> {
        let mut analyzer = Analyzer::new()?;
        analyzer.applied(&check(&analyzer, CLAIMS));
        let checked = driven::check(&analyzer, text).await?;
        Ok(checked
            .refusals()
            .next()
            .and_then(|refused| refused.refusal.clone()))
    };
    type Is = fn(&Error) -> bool;
    let cases: [(&str, Is); 6] = [
        (
            ":on :a/title",
            |e| matches!(e, Error::Untriggerable(on) if on == ":a/title"),
        ),
        (
            ":foo 1",
            |e| matches!(e, Error::Unread(all) if all == &["`:foo`"]),
        ),
        (
            ":in :session",
            |e| matches!(e, Error::Unread(all) if all == &["`:in`"]),
        ),
        (
            ":description 5",
            |e| matches!(e, Error::Unread(all) if all == &["`:description`"]),
        ),
        (
            ":in :session :foo 1",
            |e| matches!(e, Error::Unread(all) if all == &["`:foo`", "`:in`"]),
        ),
        (
            r#":description "a" :description "b""#,
            |e| matches!(e, Error::Refused(said) if said.contains("twice")),
        ),
    ];
    // A description is a rule's own, and the stored form has no place for it
    // yet.
    let described = read(&form(r#":description "said""#)).await?;
    assert!(
        matches!(&described, Some(Error::Unsupported(why)) if why.contains("`:description`")),
        "{described:?}"
    );
    for (attributes, is) in cases {
        let form = form(attributes);
        let error = read(&form).await?;
        assert!(error.as_ref().is_some_and(is), "{form}: {error:?}");
    }
    for name in [":copied", ":a/copied", "5"] {
        let form = format!("{} (demo/copied z:1)", form(&format!(":name {name}")));
        let error = read(&form).await?;
        assert!(
            matches!(&error, Some(Error::NameWithin(said)) if said == name),
            "{form}: {error:?}"
        );
    }
    for said in ["", " @name :copied", " @name :a/copied"] {
        let rule = form("");
        let form = format!("{}{said}) (demo/copied z:1)", &rule[..rule.len() - 1]);
        let error = read(&form).await?;
        assert!(error.is_none(), "{form}: {error:?}");
    }
    Ok(())
}

/// A `deduce` that says its name among its parts is refused, in every way of
/// writing one, at the name, in words that show where a name goes. One that
/// says it there is taken, and so is a concept, whose rule Dialog itself calls
/// by the relation it derives.
#[dialog_common::test]
fn it_refuses_a_name_among_the_parts_of_a_deduce() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&check(&analyzer, CLAIMS));
    let forms = |name: &str| {
        [
            format!("(rule (deduce (?t :out/text* ?x)) {name} (?t :a/title ?x))"),
            format!(
                "(deduce {{{name} :when #{{(?t :a/title ?x)}} :assert #{{(?t :out/text* ?x)}}}})"
            ),
        ]
    };
    let core = "{:when #{(?t :a/title ?x)} :assert #{(?t :out/text* ?x)}";
    // The relation it derives into is no better a name.
    for name in [":a/z", ":out/text*"] {
        let mut refused: Vec<String> = forms(&format!(":name {name}")).into();
        refused.push(format!("(deduce {core} :name {name}}})"));
        refused.push(format!("(deduce {core}}} name: {name})"));
        for form in refused {
            for checked in [check(&analyzer, &form), check_forms(&analyzer, &form)] {
                assert!(checked.steps().is_empty(), "{form}");
                let refusals: Vec<_> = checked.refusals().collect();
                assert_eq!(refusals.len(), 1, "{form}: {refusals:?}");
                assert!(
                    matches!(&refusals[0].refusal, Some(Error::NameWithin(said)) if said == name),
                    "{form}: {refusals:?}"
                );
                assert!(refusals[0].message.contains("@name"), "{refusals:?}");
                let at = refusals[0].span.and_then(|span| span.text(&form));
                assert_eq!(at, Some(name), "{form}");
            }
        }
        let mut taken = vec![
            format!("(rule (deduce (?t :out/text* ?x)) @name {name} (?t :a/title ?x))"),
            format!("(deduce {core}}} @name {name})"),
        ];
        taken.push("(rule (deduce (?t :app.k/copy ?x)) (?t :a/title ?x))".into());
        for form in taken {
            let checked = check(&analyzer, &form);
            assert!(checked.diagnostics().is_empty(), "{form}");
        }
    }
    Ok(())
}

/// A claim's `:description` is held to what any form's is: text, once.
#[dialog_common::test]
fn it_refuses_a_description_of_a_claim_that_is_not_text() -> Result<()> {
    let nothing = refused("(concept :n/one :the xyz.n/one :as text :description)")?;
    assert!(
        matches!(&nothing, Some(Error::Refused(said)) if said.contains("says nothing")),
        "{nothing:?}"
    );
    for said in [":description 5", ":description :a/b"] {
        let form = format!("(concept :n/one :the xyz.n/one :as text {said})");
        let error = refused(&form)?;
        assert!(
            matches!(&error, Some(Error::Unread(unread)) if unread == &["`:description`"]),
            "{form}: {error:?}"
        );
    }
    let twice = r#"(concept :n/one :the xyz.n/one :as text :description "a" :description "b")"#;
    let error = refused(twice)?;
    assert!(
        matches!(&error, Some(Error::Refused(said)) if said.contains("says `:description` twice")),
        "{error:?}"
    );
    let once = r#"(concept :n/one :the xyz.n/one :as text :description "a")"#;
    assert!(refused(once)?.is_none());
    Ok(())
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
    let write = "(rule (deduce (?t :out/integer* ?v)) (?t :app.k/w ?v))";
    for (concepts, expected) in [
        ("(rule (deduce (?x :app.k/w ?v)) (?x :c/v* (max ?v)))", 5),
        ("(rule (deduce (?x :app.k/w ?v)) (?x :c/v* (count ?v)))", 2),
        ("(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?v))", 4),
        (
            "(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?n) ({:of ?n :with 1} math-sum ?v))",
            5,
        ),
        (
            "(rule (deduce (?x :app.k/w ?v)) (?x :app.k/first ?v)) (rule (deduce (?x :app.k/first ?v)) (?x :c/v* (min ?v)))",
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
            "(concept :c/at :the xyz.c/at :as entity)
             (rule (deduce (?x :app.k/w ?v)) (?x :c/v* (max ?v)))
             (rule (?x :c/at! ?y) @name :app.c/copy
               (?y :app.k/w ?v)
               (assert (?x :out/integer* ?v)))",
        )
        .await?;
    notebook.submit("(assert (c:9 :c/at! c:1))").await?;
    assert_eq!(
        notebook.submit(INTEGERS).await?.0,
        vec!["(c:9 :out/integer* 5)"],
        "an effect writes it too"
    );
    Ok(())
}

/// A value the claim takes none of is taken with a warning naming the type
/// the concept's definitions bind, and concludes nothing; once a claim says
/// the type, the write is refused, `Error::Mistyped`.
#[dialog_common::test]
async fn it_warns_of_a_concepts_value_of_another_type() -> Result<()> {
    for (concept, write, bound) in [
        (
            "(rule (deduce (?x :app.k/w ?v)) (?x :c/v* (max ?v)))",
            "(rule (deduce (?t :out/text* ?v)) (?t :app.k/w ?v))",
            "integer",
        ),
        (
            "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))",
            "(rule (deduce (?t :out/integer* ?v)) (?t :app.k/w ?v))",
            "text",
        ),
        (
            "(rule (deduce (?x :app.k/w ?x)) (?x :c/t _))",
            "(rule (deduce (?t :out/text* ?v)) (?t :app.k/w ?v))",
            "entity",
        ),
    ] {
        for text in [format!("{concept} {write}"), format!("{write} {concept}")] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            let (_, said) = notebook.submit(&text).await?;
            assert_eq!(warned(&said).as_deref(), Some(bound), "{text}: {said:?}");
            for written in [INTEGERS, "(select (?t :out/text* ?v))"] {
                assert!(notebook.submit(written).await?.0.is_empty(), "{text}");
            }

            let claim = format!("(concept :k/w :the app.k/w :as {bound})");
            let text = text.replace(":app.k/w", ":k/w");
            let error = refused(&format!("{claim} {text}"))?;
            assert!(
                matches!(&error, Some(Error::Mistyped(mistyped)) if mistyped.bound == bound),
                "{claim} {text}: {error:?}"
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
    let integer = "(rule (deduce (?x :k/w* ?v)) (?x :c/v* ?v))";
    let text = "(rule (deduce (?x :k/w* ?v)) (?x :c/t ?v))";
    let writes = "(rule (deduce (?t :out/integer* ?v)) (?t :k/w* ?v))
                  (rule (deduce (?t :out/text* ?v)) (?t :k/w* ?v))";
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
        notebook.submit(MANY).await?;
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
            installed.push(rules(&format!("{MANY} {}", documents[0]))?);
        }
    }
    assert!(
        installed.windows(2).all(|pair| pair[0] == pair[1]),
        "{installed:?}"
    );
    Ok(())
}

/// A rule that reads a concept's value, whole, compared with a number, or
/// as a record's member, is the rule an earlier release installed: these
/// are the entities it had before #1165 was fixed, when a member naming no
/// layer was stored as one written `:in _` is now.
#[dialog_common::test]
fn it_keeps_the_identity_of_a_rule_that_reads_a_concepts_value() -> Result<()> {
    assert_eq!(
        rules(
            "(rule (deduce (?x :concept.k/w ?v)) (?x :c/v* (max ?v) :in _))
             (rule (deduce (?t :out/yes true)) (?t :concept.k/w ?v :in _) (?v > 1))
             (rule (deduce (?x :concept.k/f ?v)) (?x :c/f ?v :in _))
             (rule (deduce (?t :out/yes true)) (?t :concept.k/f ?v :in _))
             (rule (deduce (?t :out/yes true)) (?t :concept.k/f ?v :in _) (?v > 0.1))
             (rule (deduce (?t :concept.k/r {:m ?v})) (?t :concept.k/f ?v :in _))
             (rule (deduce (?t :out/yes true)) (?t :concept.k/r {:m ?v} :in _))
             (rule (?t :concept.k/r {:m ?v}) @name :app/e (assert (?t :out/yes true)))"
        )?,
        vec![
            "deduce:1:6CbMAGh4uzXXSxSYQNcas4UwU8msETkKZ3qir88MmE2P",
            "deduce:1:6tReXCmEnNXLhcjJMGGznmLU9jrEPzuw6xeLDHNjQHUH",
            "deduce:1:9ihdKRTzNWUnqrsQwaiBXbY2iw3L7CCZr98NDyagsbp2",
            "deduce:1:E7B6RbwTED4L5yd12xiVRPyTszosqYpXaKuS6AeRf32X",
            "deduce:1:E9LDBGCTD69ZvXjZA5dvz7ezrY4nBG8nU3hhXTAQAumY",
            "deduce:1:EVSvFqd8VY84vMWyPvRttbzd53SFmcVejABJvFB5gzEN",
            // Compares with `0.1`, not with the `0.1` a single float holds.
            "deduce:1:GfcFv8FmEppd74DLjXAupffogk7PeouB6YA5s3KUrnXD",
            "induce:1:59WqApyYfVLtbagyFpDtiTdY6F6HaeAPqX5uYHdX68eo",
        ],
    );
    Ok(())
}

/// Land the rules `text` defines on `notebook`'s branch as a peer's data
/// arrives: this replica's analyzer never reads them.
async fn from_a_peer<E: Writer>(notebook: &Notebook<E>, text: &str) -> Result<()> {
    let mut theirs = Analyzer::new()?;
    theirs.applied(&check(&theirs, CLAIMS));
    theirs.applied(&check(&theirs, LISTINGS));
    theirs.applied(&check(&theirs, "(concept :c/any :the xyz.c/any :as any)"));
    let checked = check(&theirs, text);
    assert_eq!(checked.refusals().count(), 0, "{text}");
    let mut changes = Changes::new();
    for step in checked.steps() {
        if let Step::Deduce(rule) = step {
            rule.rule.clone().assert(&mut changes);
        }
    }
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(())
}

/// A peer's definition of the concept, of a value the accepted write
/// takes none of, arrives as a peer's data does: the write concludes what
/// fits, before and after, and unrelated reads answer as they did.
async fn writes_beside_a_peers_definition<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    notebook.submit(CLAIMS).await?;
    notebook.submit(MANY).await?;
    notebook
        .submit(
            "(rule (deduce (?x :k/w* ?v)) (?x :c/v* ?v))
             (rule (deduce (?t :out/integer* ?v)) (?t :k/w* ?v))",
        )
        .await?;
    let expected = vec!["(c:1 :out/integer* 3)", "(c:1 :out/integer* 5)"];
    assert_eq!(notebook.submit(INTEGERS).await?.0, expected);

    from_a_peer(
        &notebook,
        "(concept :k/w :the xyz.k/w :as any) (rule (deduce (?x :k/w* ?v)) (?x :c/t ?v))",
    )
    .await?;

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
    let orders = permutations(parts);
    orders.into_iter().map(|order| order.join(" ")).collect()
}

/// Every order of `parts`.
fn permutations<'a>(parts: &[&'a str]) -> Vec<Vec<&'a str>> {
    let mut orders: Vec<Vec<&'a str>> = vec![Vec::new()];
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
    orders
}

const LISTINGS: &str = r#"
    (concept :c/s :the xyz.c/s :as [:done :todo])
    (concept :c/again :the xyz.c/again :as [:todo :done])
    (concept :c/done :the xyz.c/done :as [:done])
    (concept :c/wide :the xyz.c/wide :as [:done :huge])
    (concept :out/s :the xyz.out/s :as [:done :todo])
    (assert (c:1 :c/s :done))
    (assert (c:1 :c/again :todo))
    (assert (c:1 :c/done :done))
    (assert (c:1 :c/wide :huge))"#;

/// A case of a listing read through a concept, or a chain of them, is a
/// record's member, and what a rule writes where a claim of the concept
/// lists the cases, in every order of the forms.
#[dialog_common::test]
async fn it_reads_a_listed_case_through_a_concept() -> Result<()> {
    let concept = "(rule (deduce (?x :k/w ?v)) (?x :c/s ?v))";
    let chain = "(rule (deduce (?x :k/c ?v)) (?x :k/w ?v))";
    let member = "(rule (deduce (?x :k/r {:a ?v})) (?x :k/w ?v))";
    let record = "(select (?t :k/r ?v))";
    let written = "(select (?t :out/s* ?v))";
    let of_w = "(concept :k/w :the app.k/w :as [:done :todo])";
    let of_r = "(concept :k/r :the app.k/r :as {:a any})";
    for (parts, read, expected) in [
        (
            vec![of_w, of_r, concept, member],
            record,
            vec!["(c:1 :k/r {:a :done})"],
        ),
        (
            vec![
                "(concept :k/w :the app.k/w :as any) (concept :k/c :the app.k/c :as any)",
                of_r,
                concept,
                chain,
                "(rule (deduce (?x :k/r {:a ?v})) (?x :k/c ?v))",
            ],
            record,
            vec!["(c:1 :k/r {:a :done})"],
        ),
        (
            vec![
                of_w,
                concept,
                "(rule (deduce (?t :out/s* ?v)) (?t :k/w ?v))",
            ],
            written,
            vec!["(c:1 :out/s* :done)"],
        ),
        (
            vec![
                of_w,
                "(concept :k/c :the app.k/c :as [:done :todo])",
                concept,
                chain,
                "(rule (deduce (?t :out/s* ?v)) (?t :k/c ?v))",
            ],
            written,
            vec!["(c:1 :out/s* :done)"],
        ),
        (
            vec![
                of_w,
                "(concept :k/r :the app.k/r :as {:a [:done :todo]})",
                concept,
                member,
                "(rule (deduce (?t :out/s* ?v)) (?t :k/r {:a ?v}))",
            ],
            written,
            vec!["(c:1 :out/s* :done)"],
        ),
        // Two definitions list the claim's cases, whatever order each
        // listing is written in.
        (
            vec![
                "(concept :k/w :the app.k/w :as [:done :todo])",
                "(rule (deduce (?x :k/w* ?v)) (?x :c/s ?v))",
                "(rule (deduce (?x :k/w* ?v)) (?x :c/again ?v))",
                "(rule (deduce (?t :out/s* ?v)) (?t :k/w* ?v))",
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

/// A value of a concept no claim is written for need not be a case, so a
/// rule that writes it into a listing reads it by the cases (#1257): it is
/// taken in every order, whatever the definitions read, and concludes a case
/// that is listed alone.
#[dialog_common::test]
async fn it_concludes_the_listed_cases_of_a_concept() -> Result<()> {
    let write = "(rule (deduce (?t :out/s* ?v)) (?t :app.k/w ?v))";
    let wide = "(rule (deduce (?x :app.k/w ?v)) (?x :c/wide ?v))";
    let listed = "(rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))";
    for (parts, warns) in [
        (vec![wide, write], Some("[:done :huge]")),
        (vec![listed, write], None),
        (vec![listed, wide, write], Some("[:done :huge :todo]")),
    ] {
        for text in orders(&parts) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTINGS).await?;
            let (_, said) = notebook.submit(&text).await?;
            assert_eq!(warned(&said).as_deref(), warns, "{text}: {said:?}");
            let expected: &[&str] = match parts.contains(&listed) {
                true => &["(c:1 :out/s* :done)"],
                false => &[],
            };
            let rows = notebook.submit("(select (?t :out/s* ?v))").await?.0;
            assert_eq!(rows, expected, "{text}");
        }
    }
    Ok(())
}

/// A plain concept gains a definition of another type after a record's
/// member is read from it, in a later document or from a peer: a select, a
/// rule and an effect that read the member find the new values too, and
/// the document that defined them installs again.
async fn reads_a_member_of_a_later_type<E: Writer>(
    mut notebook: Notebook<E>,
    peer: bool,
) -> Result<()> {
    let concepts = "(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?v))
                    (rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))";
    let later = "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))";
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :out/derived :the xyz.out/derived :as any)
             (concept :out/written :the xyz.out/written :as any)",
        )
        .await?;
    notebook.submit(concepts).await?;
    notebook
        .submit(
            "(rule (deduce (?t :out/derived ?a)) (?t :app.k/r {:a ?a}))
             (rule (?t :app.k/r {:a ?a}) @name :app/e
               (unless (?t :out/written ?a)) (assert (?t :out/written ?a)))",
        )
        .await?;
    match peer {
        true => from_a_peer(&notebook, later).await?,
        false => {
            notebook.submit(later).await?;
        }
    }
    notebook
        .submit(r#"(assert (c:4 :c/n 4)) (assert (c:5 :c/t "t"))"#)
        .await?;
    for again in [false, true] {
        if again {
            notebook.submit(concepts).await?;
        }
        for read in [
            "(select (?t :app.k/r {:a ?a}))",
            "(select (?t :out/derived ?a))",
            "(select (?t :out/written ?a))",
        ] {
            let rows = notebook.submit(read).await?.0;
            for found in ["(c:4 ", "(c:5 "] {
                assert!(
                    rows.iter().any(|row| row.starts_with(found)),
                    "peer {peer}, again {again}, {read}: {rows:?}"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_member_of_a_later_type_on_a_volatile_branch() -> Result<()> {
    for peer in [false, true] {
        reads_a_member_of_a_later_type(Notebook::open().await?, peer).await?;
    }
    Ok(())
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_member_of_a_later_type_on_a_filesystem_branch() -> Result<()> {
    for peer in [false, true] {
        let root = tempfile::tempdir()?;
        let (operator, branch) = filesystem::branch(root.path()).await?;
        reads_a_member_of_a_later_type(Notebook::on(operator, branch)?, peer).await?;
    }
    Ok(())
}

/// A document installs again after a concept it defines gained a case, or
/// the same cases listed in another order.
#[dialog_common::test]
async fn it_installs_a_document_again_after_its_concept_gained_a_case() -> Result<()> {
    let concepts = "(rule (deduce (?x :k/w* ?v)) (?x :c/s ?v))
                    (rule (deduce (?x :k/r* {:a ?v})) (?x :k/w* ?v))";
    for (gained, expected) in [
        (":c/wide", ["{:a :done}", "{:a :huge}"]),
        (":c/again", ["{:a :done}", "{:a :todo}"]),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(LISTINGS).await?;
        notebook.submit(MANY).await?;
        notebook.submit(concepts).await?;
        notebook
            .submit(&format!("(rule (deduce (?x :k/w* ?v)) (?x {gained} ?v))"))
            .await?;
        notebook.submit(concepts).await?;
        assert_eq!(
            notebook.submit("(select (?t :k/r* {:a ?a}))").await?.0,
            expected.map(|record| format!("(c:1 :k/r* {record})")),
            "{gained}"
        );
    }
    Ok(())
}

/// Definitions of a plain concept and of a record read from it, added one
/// at a time in every order of any three: at every step a read of the
/// record's member finds what a read of the whole record does, and so does
/// a rule that reads the member, installed before any of them but one.
#[dialog_common::test]
async fn it_reads_a_member_as_it_reads_the_record() -> Result<()> {
    let base = "(rule (deduce (?x :k/w* ?v)) (?x :c/s ?v))
                (rule (deduce (?x :k/r* {:a ?v})) (?x :k/w* ?v))
                (rule (deduce (?t :out/derived* ?a)) (?t :k/r* {:a ?a}))";
    let definitions = [
        "(rule (deduce (?x :k/w* ?v)) (?x :c/n ?v))",
        "(rule (deduce (?x :k/w* ?v)) (?x :c/t ?v))",
        "(rule (deduce (?x :k/w* ?v)) (?x :c/f ?v))",
        "(rule (deduce (?x :k/w* ?v)) (?x :c/wide ?v))",
        "(rule (deduce (?x :k/w* ?v)) (?x :c/again ?v))",
        "(rule (deduce (?x :k/z* ?v)) (?x :c/v* ?v)) (rule (deduce (?x :k/r* {:a ?v})) (?x :k/z* ?v))",
    ];
    for one in definitions {
        for two in definitions {
            for three in definitions {
                if one == two || two == three || one == three {
                    continue;
                }
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                notebook.submit(MANY).await?;
                notebook.submit(LISTINGS).await?;
                notebook
                    .submit("(concept :out/derived :the xyz.out/derived :as any)")
                    .await?;
                let mut before = 0;
                for definition in [base, one, two, three] {
                    let at = format!("{one} {two} {three}, at {definition}");
                    notebook
                        .submit(definition)
                        .await
                        .map_err(|error| error.context(at.clone()))?;
                    let whole = notebook.submit("(select (?t :k/r* ?r))").await?.0;
                    assert!(whole.len() > before, "{at}: {whole:?}");
                    before = whole.len();
                    assert_eq!(
                        notebook.submit("(select (?t :k/r* {:a ?a}))").await?.0,
                        whole,
                        "{at}"
                    );
                    assert_eq!(
                        notebook
                            .submit("(select (?t :out/derived* ?a))")
                            .await?
                            .0
                            .len(),
                        whole.len(),
                        "{at}: the rule"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A write of what a record's member reads is warned of by the definitions
/// known then, whichever document each was in and however long the chain
/// from the one that gained a type. What is written is the value of the
/// rule stored later of the two that conclude it.
#[dialog_common::test]
async fn it_warns_of_a_write_by_the_definitions_known_in_any_document_order() -> Result<()> {
    let natural = "(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?v))";
    let text = "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))";
    let record = "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))";
    let chain = "(rule (deduce (?x :app.k/q {:b ?v})) (?x :app.k/r {:a ?v}))";
    let write = "(rule (deduce (?t :out/text* ?v)) (?t :app.k/q {:b ?v}))";
    for documents in [
        [natural, text, record, chain],
        [natural, record, text, chain],
        [natural, record, chain, text],
        [text, record, chain, natural],
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        for document in documents.iter().chain([&write]) {
            notebook
                .submit(document)
                .await
                .map_err(|error| error.context(format!("{documents:?}")))?;
        }
        // The two rules of `:app.k/w` conclude from facts of one commit, so
        // the one stored later gives the value (#2149): the text where its
        // rule is the later, and the number, which is no text to write,
        // where the other is.
        let place = |rule: &str| documents.iter().position(|document| *document == rule);
        let expected: Vec<&str> = match place(text) > place(natural) {
            true => vec![r#"(c:1 :out/text* "t")"#],
            false => Vec::new(),
        };
        assert_eq!(
            notebook.submit("(select (?t :out/text* ?v))").await?.0,
            expected,
            "{documents:?}"
        );
    }
    let checked = check(&claimed()?, &format!("{natural} {record} {chain} {write}"));
    assert_eq!(checked.refusals().count(), 0);
    assert_eq!(warned(checked.diagnostics()).as_deref(), Some("natural"));
    Ok(())
}

/// A view's handler sends what a concept's read binds, whole or as a
/// record's member, and is warned of where the command's field takes no
/// such value.
#[dialog_common::test]
async fn it_sends_what_a_concepts_read_binds() -> Result<()> {
    for read in ["(?t :app.k/w ?v)", "(?t :app.k/r {:a ?v})"] {
        for (value, bound) in [(":c/t", None), (":c/n", Some("natural"))] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            let (_, said) = notebook
                .submit(&format!(
                    "(rule (deduce (?x :app.k/w ?v)) (?x {value} ?v))
                     (rule (deduce (?x :app.k/r {{:a ?v}})) (?x :app.k/w ?v))
                     (view/html (?t :v/row ?row) {read}
                       (?row = [:li {{:onclick (:a/make! {{:n ?v}})}} \"x\"]))"
                ))
                .await?;
            assert_eq!(warned(&said).as_deref(), bound, "{read} {value}: {said:?}");
        }
    }
    Ok(())
}

/// The sets of definitions the verdicts of a write are compared over, each
/// a document of its own, and the read of what the last concept holds.
fn definition_sets() -> Vec<(Vec<&'static str>, &'static str)> {
    let done = "(rule (deduce (?x :app.k/w ?v)) (?x :c/done ?v))";
    let todo = "(rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))";
    let wide = "(rule (deduce (?x :app.k/w ?v)) (?x :c/wide ?v))";
    let natural = "(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?v))";
    let text = "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))";
    let record = "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))";
    let chain = "(rule (deduce (?x :app.k/q {:b ?v})) (?x :app.k/r {:a ?v}))";
    // Around: through itself, and through a type with no end.
    let again = "(rule (deduce (?x :app.k/w ?v)) (?x :app.k/q {:b ?v}))";
    let endless = "(rule (deduce (?x :app.k/w ?v)) (?x :app.k/r ?v))";
    // A value two reads type, one of them of a concept of two types.
    let both = "(rule (deduce (?x :app.k/w ?v)) (?x :app.k/p ?v) (?x :c/n ?v))";
    let one = "(rule (deduce (?x :app.k/p ?v)) (?x :c/t ?v))";
    let other = "(rule (deduce (?x :app.k/p ?v)) (?x :c/n ?v))";
    let (a, b) = ("(?t :app.k/r {:a ?v})", "(?t :app.k/q {:b ?v})");
    vec![
        (vec![done, todo, record], a),
        (vec![done, wide, record], a),
        (vec![natural, text, record], a),
        (vec![done, todo, record, chain], b),
        (vec![natural, text, record, chain], b),
        (vec![natural, record, chain, again], b),
        (vec![todo, record, chain, again], b),
        (vec![todo, record, endless], a),
        (vec![both, one, other, record], a),
    ]
}

/// The targets the writes are of.
const TARGETS: [&str; 3] = [":out/s*", ":out/text*", ":out/integer*"];

/// An analyzer that has read the claims.
fn claimed() -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&check(&analyzer, CLAIMS));
    analyzer.applied(&check(&analyzer, LISTINGS));
    Ok(analyzer)
}

/// What `analyzer` says of a write of `read` into each target: the
/// refusal's words or the warning's, or that it is taken with neither.
fn verdicts(analyzer: &Analyzer, read: &str) -> Vec<Option<String>> {
    TARGETS
        .iter()
        .map(|target| {
            let write = format!("(rule (deduce (?t {target} ?v)) {read})");
            let checked = check(analyzer, &write);
            let warned = warned(checked.diagnostics());
            let refused = checked.refusals().next();
            refused.map(|refused| refused.message.clone()).or(warned)
        })
        .collect()
}

/// Whether `document` is taken, and kept.
fn taken(analyzer: &mut Analyzer, document: &str) -> bool {
    let checked = check(analyzer, document);
    analyzer.applied(&checked);
    checked.refusals().next().is_none()
}

/// A write of what a concept reads is taken or refused, and for the same
/// reason, in every order the definitions come in, each a document of its
/// own, and in one document.
#[dialog_common::test]
async fn it_gives_a_write_one_verdict_in_any_document_order() -> Result<()> {
    for (definitions, read) in definition_sets() {
        let mut whole = claimed()?;
        assert!(taken(&mut whole, &definitions.join(" ")), "{definitions:?}");
        let expected = verdicts(&whole, read);
        let mut orders = 0;
        for order in permutations(&definitions) {
            let mut analyzer = claimed()?;
            // A concept is defined after the one it reads.
            if order.iter().all(|document| taken(&mut analyzer, document)) {
                orders += 1;
                assert_eq!(verdicts(&analyzer, read), expected, "{order:?}");
            }
        }
        assert!(orders > 0, "{definitions:?}");
    }
    Ok(())
}

/// The smallest program whose write was judged one way in one order and
/// another in the others: the reader defined between the concept's two
/// definitions.
#[dialog_common::test]
async fn it_reads_a_case_the_concept_gained_after_its_reader() -> Result<()> {
    let mut analyzer = claimed()?;
    for document in [
        "(rule (deduce (?x :app.k/w ?v)) (?x :c/done ?v))",
        "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))",
        "(rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))",
    ] {
        assert!(taken(&mut analyzer, document), "{document}");
    }
    let listed = check(
        &analyzer,
        "(rule (deduce (?t :out/s* ?v)) (?t :app.k/r {:a ?v}))",
    );
    assert_eq!(listed.refusals().count(), 0);
    assert_eq!(warned(listed.diagnostics()), None);
    let misfit = check(
        &analyzer,
        "(rule (deduce (?t :out/text* ?v)) (?t :app.k/r {:a ?v}))",
    );
    assert_eq!(misfit.refusals().count(), 0);
    assert_eq!(
        warned(misfit.diagnostics()).as_deref(),
        Some("[:done :todo]")
    );
    Ok(())
}

/// The rules `document` installs once checked, retracted.
fn retraction(analyzer: &mut Analyzer, document: &str) -> String {
    let checked = check(analyzer, document);
    analyzer.applied(&checked);
    assert_eq!(checked.refusals().count(), 0, "{document}");
    checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(format!("(uninstall {})", rule.this())),
            _ => None,
        })
        .collect()
}

/// Once a definition is retracted, a write is told what one told by the
/// definitions left alone is, wherever among them the retracted one came,
/// and what it was told before once the definition is given again.
#[dialog_common::test]
async fn it_judges_a_write_by_the_definitions_left_after_a_retraction() -> Result<()> {
    let mut compared = 0;
    for (definitions, read) in definition_sets() {
        for order in permutations(&definitions) {
            for gone in &order {
                let mut without = claimed()?;
                let mut analyzer = claimed()?;
                let mut retract = String::new();
                let mut kept = true;
                for document in &order {
                    if document == gone {
                        let mut trial = analyzer.clone();
                        kept &= taken(&mut trial, document);
                        if kept {
                            retract = retraction(&mut analyzer, document);
                        }
                    } else {
                        kept &= taken(&mut without, document) && taken(&mut analyzer, document);
                    }
                }
                if !kept {
                    continue;
                }
                compared += 1;
                let before = verdicts(&analyzer, read);
                assert!(taken(&mut analyzer, &retract), "{retract}");
                let left = verdicts(&analyzer, read);
                let alone = verdicts(&without, read);
                assert_eq!(left, alone, "{order:?} without {gone}");
                assert!(taken(&mut analyzer, gone));
                assert_eq!(
                    verdicts(&analyzer, read),
                    before,
                    "{order:?} with {gone} again"
                );
            }
        }
    }
    assert!(compared > 50, "{compared}");
    Ok(())
}

/// Definitions that arrive from a peer, wherever among this replica's own,
/// change no verdict here: this replica checks by the definitions it was
/// given, and the write it takes concludes what fits (what does not is set
/// aside, [`writes_beside_a_peers_definition`]).
async fn judges_a_write_beside_a_peers_definition<E: Writer>(
    mut notebooks: Vec<Notebook<E>>,
) -> Result<()> {
    let documents = [
        "(rule (deduce (?x :app.k/w ?v)) (?x :c/done ?v))",
        "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))",
        "(rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))",
    ];
    for (arrives, notebook) in notebooks.iter_mut().enumerate() {
        notebook.submit(CLAIMS).await?;
        notebook.submit(LISTINGS).await?;
        notebook.submit(r#"(assert (c:2 :c/t "u"))"#).await?;
        for (at, document) in documents.iter().enumerate() {
            if at == arrives {
                from_a_peer(notebook, "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))").await?;
            }
            notebook.submit(document).await?;
        }
        if arrives == documents.len() {
            from_a_peer(notebook, "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))").await?;
        }
        let (_, said) = notebook
            .submit("(rule (deduce (?t :out/text* ?v)) (?t :app.k/r {:a ?v}))")
            .await?;
        assert_eq!(
            warned(&said).as_deref(),
            Some("[:done :todo]"),
            "{arrives}: {said:?}"
        );
        assert_eq!(
            notebook.submit("(select (?t :out/text* ?v))").await?.0,
            vec![r#"(c:2 :out/text* "u")"#],
            "{arrives}: what the peer's definition binds is concluded"
        );
        let (_, said) = notebook
            .submit("(rule (deduce (?t :out/s* ?v)) (?t :app.k/r {:a ?v}))")
            .await?;
        assert_eq!(warned(&said), None, "{arrives}: {said:?}");
        assert_eq!(
            notebook.submit("(select (?t :out/s* ?v))").await?.0,
            vec!["(c:1 :out/s* :done)"],
            "{arrives}: no text the peer's definition binds is concluded"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_judges_a_write_beside_a_peers_definition_on_a_volatile_branch() -> Result<()> {
    let mut notebooks = Vec::new();
    for _ in 0..4 {
        notebooks.push(Notebook::open().await?);
    }
    judges_a_write_beside_a_peers_definition(notebooks).await
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_judges_a_write_beside_a_peers_definition_on_a_filesystem_branch() -> Result<()> {
    let roots: Vec<_> = (0..4)
        .map(|_| tempfile::tempdir())
        .collect::<Result<_, _>>()?;
    let mut notebooks = Vec::new();
    for root in &roots {
        let (operator, branch) = filesystem::branch(root.path()).await?;
        notebooks.push(Notebook::on(operator, branch)?);
    }
    judges_a_write_beside_a_peers_definition(notebooks).await
}

/// A definition refused beside others that are kept, form by form, has no
/// part in what a write is told.
#[dialog_common::test]
async fn it_judges_a_write_without_a_refused_definition() -> Result<()> {
    let kept = "(rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))";
    for refused in [
        "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v) (?v > ?unbound))",
        "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v) (?x :c/undeclared ?v))",
    ] {
        for text in [format!("{kept} {refused}"), format!("{refused} {kept}")] {
            let mut analyzer = claimed()?;
            let checked = check_forms(&analyzer, &text);
            analyzer.applied(&checked);
            assert!(checked.refusals().count() > 0, "{text}");
            let mut alone = claimed()?;
            assert!(taken(&mut alone, kept));
            let read = "(?t :app.k/w ?v)";
            assert_eq!(verdicts(&analyzer, read), verdicts(&alone, read), "{text}");
        }
    }
    Ok(())
}

/// The claims of the programs below.
const CASES: &str = "
    (concept :c/s :the xyz.c/s :as [:done :todo])
    (concept :c/again :the xyz.c/again :as [:todo :done])
    (concept :c/done :the xyz.c/done :as [:done])
    (concept :c/wide :the xyz.c/wide :as [:done :huge])
    (concept :c/n :the xyz.c/n :as natural)
    (concept :out/s :the xyz.out/s :as [:done :todo])
    (concept :out/three :the xyz.out/three :as [:done :huge :todo])
    (concept :out/n :the xyz.out/n :as natural)
    (concept :out/t :the xyz.out/t :as text)
    (concept :do/it :the xyz.do/it :as {:v text})
    (concept :c/t :the xyz.c/t :as text)
    (concept :c/any :the xyz.c/any :as any)
    (concept :c/e :the xyz.c/e :as entity)";

/// What `write` is told in a document of its own after `documents`: the
/// type a warning names, `unlisted` for a refusal, `Error::Unlisted`, or
/// `taken`.
fn told(documents: &[&str], write: &str) -> Result<String> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for document in std::iter::once(&CASES).chain(documents) {
        assert!(taken(&mut analyzer, document), "{documents:?}: {document}");
    }
    let checked = check(&analyzer, write);
    let Some(refused) = checked.refusals().next() else {
        return Ok(warned(checked.diagnostics()).unwrap_or("taken".into()));
    };
    match &refused.refusal {
        Some(Error::Unlisted(..)) => Ok("unlisted".into()),
        other => anyhow::bail!("{documents:?} {write}: {other:?}"),
    }
}

/// Programs whose definitions come before, after and beside the reader,
/// again, and with the write, each with the verdict the same definitions
/// give in one document.
#[dialog_common::test]
async fn it_judges_a_write_as_one_document_of_its_definitions_does() -> Result<()> {
    let s = "(rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))";
    let again = "(rule (deduce (?x :app.k/w ?v)) (?x :c/again ?v))";
    let done = "(rule (deduce (?x :app.k/w ?v)) (?x :c/done ?v))";
    let wide = "(rule (deduce (?x :app.k/w ?v)) (?x :c/wide ?v))";
    let natural = "(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?v))";
    let r = "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))";
    let c = "(rule (deduce (?x :app.k/c ?v)) (?x :app.k/w ?v))";
    let through = "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/c ?v))";
    let s_r = &format!("{s} {r}");
    let wide_r = &format!("{wide} {r}");
    let again_r = &format!("{again} {r}");
    let s_c = &format!("{s} {c}");
    let s_wide_r = &format!("{s} {wide} {r}");
    let (from_r, from_c) = ("(?t :app.k/r {:a ?v})", "(?t :app.k/c ?v)");
    let all = "[:done :huge :todo]";
    let programs: Vec<(Vec<&str>, &str, &str, &str)> = vec![
        (vec![s_r, wide], ":out/three*", from_r, "taken"),
        (vec![s_r, wide], ":out/t*", from_r, all),
        (vec![s_r, wide], ":out/s*", from_r, all),
        (vec![wide_r, s], ":out/n*", from_r, all),
        (vec![s_c, wide], ":out/three*", from_c, "taken"),
        (vec![s_c, wide], ":out/t*", from_c, all),
        (vec![again_r, done], ":out/s*", from_r, "taken"),
        (vec![again_r, done], ":out/t*", from_r, "[:done :todo]"),
        // Installed again, whole and one by one.
        (vec![s_r, wide, s_wide_r], ":out/three*", from_r, "taken"),
        (vec![s_r, wide, s, wide, r], ":out/three*", from_r, "taken"),
        // The record again beside the late definition.
        (vec![s_r, wide_r], ":out/three*", from_r, "taken"),
        // A case it had already changes nothing.
        (vec![s_r, done], ":out/s*", from_r, "taken"),
    ];
    for (documents, target, read, expected) in programs {
        let write = format!("(rule (deduce (?t {target} ?v)) {read})");
        assert_eq!(told(&documents, &write)?, expected, "{documents:?} {write}");
        let whole = documents.join(" ");
        assert_eq!(told(&[&whole], &write)?, expected, "{whole} {write}");
    }

    // The write in the document of the late definition.
    let write = "(rule (deduce (?t :out/t* ?v)) (?t :app.k/r {:a ?v}))";
    assert_eq!(told(&[s_r], &format!("{wide} {write}"))?, all);

    // A member the late definition does not feed.
    let other = "(rule (deduce (?x :app.k/z ?v)) (?x :c/s ?v))";
    let two = "(rule (deduce (?x :app.k/u {:a ?v :b ?b})) (?x :app.k/w ?v) (?x :app.k/z ?b))";
    let beside = "(rule (deduce (?t :out/t* ?b)) (?t :app.k/u {:b ?b}))";
    assert_eq!(told(&[wide, other, two, natural], beside)?, "[:done :todo]");

    // A chain, in every order it can be defined in.
    let mut orders = 0;
    for order in permutations(&[c, through, s, wide]) {
        let mut analyzer = Analyzer::new()?;
        analyzer.applied(&check(&analyzer, CASES));
        if order.iter().all(|document| taken(&mut analyzer, document)) {
            orders += 1;
            assert_eq!(told(&order, write)?, all, "{order:?}");
        }
    }
    assert!(orders > 1);

    // A send from a view's handler.
    let view = "(view/html (?t :v/row ?row) (?t :app.k/r {:a ?v})
                  (?row = [:li {:onclick (:do/it! {:v ?v})} \"x\"]))";
    assert_eq!(told(&[s, r, wide], view)?, all);
    Ok(())
}

/// A concept defined only through itself holds nothing: no definition says
/// a type to warn of, and a write of it is taken.
#[dialog_common::test]
async fn it_takes_the_value_of_a_concept_defined_only_through_itself() -> Result<()> {
    for documents in [
        "(rule (deduce (?x :app.k/w ?v)) (?x :app.k/w ?v))",
        "(rule (deduce (?x :app.k/w ?v)) (?x :app.k/c ?v)) (rule (deduce (?x :app.k/c ?v)) (?x :app.k/w ?v))",
    ] {
        for target in [":out/t*", ":out/n*"] {
            let write = format!("(rule (deduce (?t {target} ?v)) (?t :app.k/w ?v))");
            assert_eq!(told(&[documents], &write)?, "taken", "{documents}");
        }
    }
    Ok(())
}

/// Recursive definitions, and ones of `any`, give a write one verdict in
/// one document and in any order apart, the step of a recursion before its
/// base among them. Each of the four tests that call this takes one group
/// of definitions in four, so none outlasts a test's time in a browser.
fn judges_a_write_of_a_recursive_concept(part: usize) -> Result<()> {
    let steps = [
        "(rule (deduce (?x :app.k/a {:m ?v})) (?x :c/e ?y) (?y :app.k/a {:m ?v}))",
        "(rule (deduce (?x :app.k/a {:m ?v})) (?x :app.k/b {:n ?v}))",
        "(rule (deduce (?x :app.k/a {:m ?v})) (?x :app.k/p ?v))",
        "(rule (deduce (?x :app.k/a {:m ?v})) (?x :c/any ?v))",
    ];
    let back = [
        "(rule (deduce (?x :app.k/b {:n ?v})) (?x :app.k/a {:m ?v}))",
        "(rule (deduce (?x :app.k/p ?v)) (?x :app.k/a {:m ?v}))",
    ];
    // Each from its claim, and through a concept of a plain value: records
    // whose members two claims type unlike are not one concept's.
    let bases: Vec<String> = ["s", "done", "wide", "t", "n"]
        .iter()
        .flat_map(|read| {
            [
                format!("(rule (deduce (?x :app.k/a {{:m ?v}})) (?x :c/{read} ?v))"),
                format!(
                    "(rule (deduce (?x :app.k/w-{read} ?v)) (?x :c/{read} ?v))
                     (rule (deduce (?x :app.k/a {{:m ?v}})) (?x :app.k/w-{read} ?v))"
                ),
            ]
        })
        .collect();
    let writes = [":out/s*", ":out/three*", ":out/t*", ":out/n*"]
        .map(|target| format!("(rule (deduce (?t {target} ?v)) (?t :app.k/a {{:m ?v}}))"));
    let mut groups: Vec<Vec<&str>> = Vec::new();
    for (at, base) in bases.iter().enumerate() {
        for step in steps {
            let mut group = vec![step, base.as_str()];
            group.extend(back.iter().filter(|back| {
                (step.contains(":app.k/b") && back.contains("(deduce (?x :app.k/b {:n ?v}))"))
                    || (step.contains(":app.k/p") && back.contains("(deduce (?x :app.k/p ?v))"))
            }));
            groups.push(group.clone());
            for other in &bases[at + 1..] {
                groups.push(group.iter().copied().chain([other.as_str()]).collect());
            }
        }
    }
    let verdicts = |documents: &[&str]| -> Result<Option<Vec<String>>> {
        let mut analyzer = Analyzer::new()?;
        analyzer.applied(&check(&analyzer, CASES));
        if !documents
            .iter()
            .all(|document| taken(&mut analyzer, document))
        {
            return Ok(None);
        }
        let told = writes.iter().map(|write| told(documents, write));
        told.collect::<Result<_>>().map(Some)
    };
    let (mut compared, mut apart) = (0, 0);
    for group in groups.iter().skip(part).step_by(4) {
        let Some(expected) = verdicts(&[&group.join(" ")])? else {
            continue;
        };
        compared += 1;
        for order in permutations(group) {
            if let Some(found) = verdicts(&order)? {
                apart += 1;
                assert_eq!(found, expected, "{order:?}");
            }
        }
    }
    assert!(
        compared >= 50 && apart >= 200,
        "{compared} groups, {apart} orders"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_judges_a_write_of_a_recursive_concept_in_any_document_order_first() -> Result<()> {
    judges_a_write_of_a_recursive_concept(0)
}

#[dialog_common::test]
async fn it_judges_a_write_of_a_recursive_concept_in_any_document_order_second() -> Result<()> {
    judges_a_write_of_a_recursive_concept(1)
}

#[dialog_common::test]
async fn it_judges_a_write_of_a_recursive_concept_in_any_document_order_third() -> Result<()> {
    judges_a_write_of_a_recursive_concept(2)
}

#[dialog_common::test]
async fn it_judges_a_write_of_a_recursive_concept_in_any_document_order_fourth() -> Result<()> {
    judges_a_write_of_a_recursive_concept(3)
}

/// The program that told it: a recursion's step, then its base, each a
/// document, and the other way round.
#[dialog_common::test]
async fn it_judges_a_write_alike_with_a_recursion_before_its_base() -> Result<()> {
    let step = "(rule (deduce (?x :app.k/a {:m ?v})) (?x :c/e ?y) (?y :app.k/a {:m ?v}))";
    let base = "(rule (deduce (?x :app.k/a {:m ?v})) (?x :c/s ?v))";
    for documents in [vec![step, base], vec![base, step]] {
        let write = |target| format!("(rule (deduce (?t {target} ?v)) (?t :app.k/a {{:m ?v}}))");
        assert_eq!(told(&documents, &write(":out/s*"))?, "taken");
        assert_eq!(told(&documents, &write(":out/t*"))?, "[:done :todo]");
    }
    Ok(())
}

/// A chain of `levels` concepts, each of a record holding the one before
/// twice, in a member of its own, through a plain value.
fn doubling(levels: usize) -> String {
    let mut text = "(rule (deduce (?x :app.k/p0 ?v)) (?x :c/s ?v))
         (rule (deduce (?x :app.k/a0 {:m ?v :n ?v})) (?x :app.k/p0 ?v))"
        .to_string();
    for at in 1..=levels {
        text.push_str(&format!(
            "(rule (deduce (?x :app.k/p{at} ?v)) (?x :app.k/a{} ?v))
             (rule (deduce (?x :app.k/a{at} {{:m ?v :n ?v}})) (?x :app.k/p{at} ?v))",
            at - 1
        ));
    }
    text
}

/// A type that doubles at every step is held to a size, so a document of
/// two hundred steps is checked, and so is a ring of them: 2 to the 200th
/// members would not be.
#[dialog_common::test]
async fn it_checks_a_document_whose_types_double() -> Result<()> {
    let write = |at| format!("(rule (deduce (?t :out/t* ?v)) (?t :app.k/a{at} {{:m ?v}}))");
    let chain = doubling(200);
    let ring =
        format!("{chain} (rule (deduce (?x :app.k/a0 {{:m ?v :n ?v}})) (?x :app.k/p200 ?v))");
    // Near its start the type is whole, and at its end a record still.
    assert_eq!(told(&[&chain], &write(0))?, "[:done :todo]");
    let once = "{:m [:done :todo] :n [:done :todo]}";
    assert_eq!(told(&[&chain], &write(1))?, once);
    assert!(told(&[&chain], &write(200))?.starts_with("{:m {:m"));
    // Around the ring a case is held beside a record: any of them fits.
    assert_eq!(told(&[&ring], &write(0))?, "taken");
    Ok(())
}

/// A type of a thousand members is kept whole, and one of more loses the
/// levels past it: eight levels of two members each hold 510 members, and
/// nine 1,022. A record in a record two hundred deep holds two hundred, so
/// a value at its end is still told. A record left out is a record still:
/// it is no text and no case, in a claim's value or a member of it.
#[dialog_common::test]
async fn it_keeps_a_type_of_a_thousand_members_whole() -> Result<()> {
    let chain = doubling(8);
    let bound = |at| {
        told(
            &[&chain],
            &format!("(rule (deduce (?t :out/t* ?v)) (?t :app.k/a{at} ?v))"),
        )
    };
    assert_eq!(bound(7)?.matches("[:done :todo]").count(), 256);
    assert_eq!(bound(8)?.matches("{}").count(), 256);
    assert_eq!(bound(8)?.matches("[:done :todo]").count(), 0);

    let deep = doubling(199).replace(" :n ?v", "");
    let end = told(
        &[&deep],
        "(rule (deduce (?t :out/t* ?v)) (?t :app.k/a199 ?v))",
    )?;
    assert_eq!(end.matches("{:m").count(), 200);
    assert!(end.contains("{:m [:done :todo]}"));

    // Thirty members of thirty each are 930, and of thirty-two 1,056.
    for (wide, told_as) in [(30, "{:m0 [:done :todo] "), (32, "{}")] {
        let members: String = (0..wide).map(|at| format!(":m{at} ?v ")).collect();
        let document = format!(
            "(rule (deduce (?x :app.k/p ?v)) (?x :c/s ?v))
             (rule (deduce (?x :app.k/a {{{members}}})) (?x :app.k/p ?v))
             (rule (deduce (?x :app.k/q ?v)) (?x :app.k/a ?v))
             (rule (deduce (?x :app.k/b {{{members}}})) (?x :app.k/q ?v))
             (concept :out/r :the xyz.out/r :as {{:a text}})"
        );
        let written = |head| {
            let write = format!("(rule (deduce (?t {head})) (?t :app.k/b {{:m0 ?v}}))");
            told(&[&document], &write)
        };
        assert!(written(":out/t* ?v")?.starts_with(told_as));
        assert!(written(":out/r* {:a ?v}")?.starts_with(told_as));
        // A record is no case, left out or not.
        assert!(written(":out/s* ?v")?.starts_with(told_as));
    }
    Ok(())
}

/// Whether a value printed is of a type.
type OfType = fn(&str) -> bool;

/// The types a target is claimed as, one it holds many of and one it
/// holds one of, and whether a value printed is of the type. A listing's
/// cases are entities, and one it does not list is stored still, once a
/// definition that comes later reads it (#1257).
const STORED: [(&str, &str, OfType); 5] = [
    ("t", "text", |value| value.starts_with('"')),
    ("n", "natural", |value| value.parse::<u64>().is_ok()),
    ("i", "integer", |value| value.parse::<i64>().is_ok()),
    ("s", "[:done :todo]", entity),
    ("e", "entity", entity),
];

fn entity(value: &str) -> bool {
    value.contains(':') && !value.starts_with('"')
}

/// How a rule reads what the concepts bind as `?v`.
const READS: [(&str, &str); 8] = [
    ("whole", "(?y :k/w* ?v)"),
    ("member", "(?y :k/r* {:a ?v})"),
    ("direct", "(?y :k/d* {:a ?v})"),
    ("chain", "(?y :k/q* {:b ?v})"),
    ("tied", "(?y :k/w* ?w) (?v = ?w)"),
    ("unless", "(?y :k/w* ?v) (unless (?y :c/f ?v))"),
    ("open", "(?y :k/x* ?v)"),
    ("beside", "(?y :k/w* ?v) (?y :c/any ?v)"),
];

/// `text` with each concept it names the one of one value, where `star`
/// is not there to say it holds many.
fn one_valued(text: &str, star: &str) -> String {
    match star {
        "" => text.replace("* ", "-one "),
        _ => text.to_string(),
    }
}

/// The claims of the concepts [`READS`] reads, of `any`, for those that hold
/// many values and those that hold one.
fn of_any() -> String {
    let claims: String = [
        ("w", "any"),
        ("x", "any"),
        ("d", "{:a any}"),
        ("r", "{:a any}"),
        ("q", "{:b any}"),
    ]
    .iter()
    .map(|(name, value)| format!("(concept :k/{name} :the xyz.k/{name} :as {value})"))
    .collect();
    let one = claims.replace(" :the xyz.k/", "-one :the xyz.one/");
    format!("{claims} {one}")
}

/// Every write a check takes, of what a concept two definitions give
/// values binds, is stored only where the value is of the target's type,
/// told by reading the target through a claim of `any`: the second
/// definition before the write, after it, or from a peer, for a `deduce`
/// and an effect, into a relation of one value and of many. Answers how
/// many writes were taken and how many values they stored.
async fn stores_values_of_the_type_written<E: Writer>(
    mut notebook: Notebook<E>,
    [first, second]: [&str; 2],
    arrival: &str,
) -> Result<(usize, usize)> {
    notebook.submit(CLAIMS).await?;
    notebook.submit(LISTINGS).await?;
    let mut claims =
        "(concept :c/any :the xyz.c/any :as any) (concept :c/go :the xyz.c/go :as entity)"
            .to_string();
    claims.push_str(&of_any());
    let mut writes = Vec::new();
    for (target, kind, _) in STORED {
        for (read, premises) in READS {
            for star in ["*", ""] {
                for word in ["deduce", "effect"] {
                    let many = if star.is_empty() { "one" } else { "many" };
                    let name = format!("{target}-{read}-{many}-{word}");
                    claims.push_str(&format!(
                        "(concept :out/{name} :the xyz.out/{name} :as {kind})
                         (concept :raw/{name} :the xyz.out/{name} :as any)"
                    ));
                    let fact = format!("(?y :out/{name}{star} ?v)");
                    let premises = one_valued(premises, star);
                    writes.push((
                        format!(":raw/{name}{star}"),
                        match word {
                            "deduce" => format!("(rule (deduce {fact}) {premises})"),
                            _ => format!(
                                "(rule (_ :c/go! ?y) @name :app.write/{name}
                                   {premises} (assert {fact}))"
                            ),
                        },
                    ));
                }
            }
        }
    }
    notebook.submit(&claims).await?;
    let define = |read: &str| {
        let greatest = if read.ends_with('*') {
            "(max ?v)"
        } else {
            "?v"
        };
        format!(
            "(rule (deduce (?x :k/w* ?v)) (?x :c/{read} ?v))
             (rule (deduce (?x :k/w-one ?v)) (?x :c/{read} {greatest}))"
        )
    };
    // A record of the value itself.
    let direct = |read: &str| {
        let greatest = if read.ends_with('*') {
            "(max ?v)"
        } else {
            "?v"
        };
        format!(
            "(rule (deduce (?x :k/d* {{:a ?v}})) (?x :c/{read} ?v))
             (rule (deduce (?x :k/d-one {{:a ?v}})) (?x :c/{read} {greatest}))"
        )
    };
    let readers = "(rule (deduce (?x :k/r* {:a ?v})) (?x :k/w* ?v))
                   (rule (deduce (?x :k/q* {:b ?v})) (?x :k/r* {:a ?v}))
                   (rule (deduce (?x :k/x* ?v)) (?x :c/any ?v))";
    notebook
        .submit(&format!(
            r#"{} {} {readers} {}
               (assert (c:2 :c/s :done)) (assert (c:2 :c/t "u")) (assert (c:2 :c/n 7))
               (assert (c:3 :c/any "a")) (assert (c:4 :c/any 9)) (assert (c:5 :c/any -9))
               (assert (c:6 :c/any :done)) (assert (c:7 :c/any c:1))"#,
            define(first),
            direct(first),
            one_valued(readers, "")
        ))
        .await?;
    if arrival == "before" {
        notebook.submit(&define(second)).await?;
        let _ = notebook.submit(&direct(second)).await;
    }
    let mut taken = Vec::new();
    for (raw, write) in &writes {
        match notebook.submit(write).await {
            Ok(_) => taken.push(raw),
            Err(error) => assert!(
                matches!(
                    error.downcast_ref::<Error>(),
                    Some(Error::Mistyped(_) | Error::Unlisted(_))
                ),
                "{write}: {error:?}"
            ),
        }
    }
    match arrival {
        "after" => {
            notebook.submit(&define(second)).await?;
            let _ = notebook.submit(&direct(second)).await;
        }
        "peer" => {
            from_a_peer(&notebook, &format!("{} {}", of_any(), define(second))).await?;
            from_a_peer(&notebook, &format!("{} {}", of_any(), direct(second))).await?;
        }
        _ => {}
    }
    for subject in 1..=7 {
        notebook
            .submit(&format!("(assert (go:{subject} :c/go! c:{subject}))"))
            .await?;
    }
    let mut stored = 0;
    for raw in &taken {
        let target = raw.trim_start_matches(":raw/").split('-').next();
        let of_type = STORED
            .iter()
            .find(|(name, _, _)| target == Some(name))
            .map(|(_, _, of_type)| of_type)
            .ok_or_else(|| anyhow::anyhow!("{raw}"))?;
        let mark = format!(" {raw} ");
        for row in notebook.submit(&format!("(select (?t {raw} ?v))")).await?.0 {
            let value = row
                .split_once(&mark)
                .map(|(_, value)| value.trim_end_matches(')'))
                .ok_or_else(|| anyhow::anyhow!("{row}"))?;
            assert!(of_type(value), "{first}, {second} {arrival}: {row}");
            stored += 1;
        }
    }
    Ok((taken.len(), stored))
}

/// Pairs of definitions, each type before another and after one, and when
/// the second comes. The whole grid of five by five was run once.
const PAIRS: [([&str; 2], &str); 8] = [
    (["s", "t"], "before"),
    (["s", "t"], "after"),
    (["t", "n"], "peer"),
    (["n", "v*"], "after"),
    (["v*", "n"], "peer"),
    (["t", "any"], "after"),
    (["any", "s"], "before"),
    (["any", "t"], "peer"),
];

#[dialog_common::test]
async fn it_stores_no_value_of_another_type_on_a_volatile_branch() -> Result<()> {
    for (pair, arrival) in PAIRS {
        let notebook = Notebook::open().await?;
        let (taken, stored) = stores_values_of_the_type_written(notebook, pair, arrival).await?;
        assert!(
            taken >= 40 && stored >= 50,
            "{pair:?} {arrival}: {taken}, {stored}"
        );
    }
    Ok(())
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_no_value_of_another_type_on_a_filesystem_branch() -> Result<()> {
    for (pair, arrival) in [PAIRS[1], PAIRS[2]] {
        let root = tempfile::tempdir()?;
        let (operator, branch) = filesystem::branch(root.path()).await?;
        let notebook = Notebook::on(operator, branch)?;
        let (taken, stored) = stores_values_of_the_type_written(notebook, pair, arrival).await?;
        assert!(
            taken >= 40 && stored >= 50,
            "{pair:?} {arrival}: {taken}, {stored}"
        );
    }
    Ok(())
}

/// A value of another type does not take the place of the one a relation
/// of one value holds.
#[dialog_common::test]
async fn it_keeps_the_value_held_where_a_concept_reads_another_type() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(MANY).await?;
    notebook.submit(LISTINGS).await?;
    for document in [
        r#"(concept :out/t :the xyz.out/t :as text) (concept :raw/t :the xyz.out/t :as any)
           (concept :c/go :the xyz.c/go :as entity) (assert (c:2 :c/s :done)) (assert (c:2 :out/t "kept"))"#,
        "(rule (deduce (?x :k/w* ?v)) (?x :c/s ?v))",
        "(rule (deduce (?x :k/w* ?v)) (?x :c/t ?v))",
        "(rule (?x :c/go! ?y) @name :app.c/x (?y :k/w* ?v) (assert (?y :out/t ?v)))",
        "(assert (c:7 :c/go! c:2))",
    ] {
        notebook.submit(document).await?;
    }
    assert_eq!(
        notebook.submit("(select (?t :raw/t ?v))").await?.0,
        vec![r#"(c:2 :raw/t "kept")"#]
    );
    Ok(())
}

/// A document that retracts a definition of a concept, and does not give
/// it again, is not warned by that definition, but by the one left, in
/// whatever order its forms are (#1267), through a chain too; one that gives
/// it again, where it is the only one, is. A write into a listing is told alike.
#[dialog_common::test]
async fn it_warns_by_no_definition_its_document_retracts() -> Result<()> {
    let natural = "(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?v))";
    let record = "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))";
    let mut analyzer = claimed()?;
    let retract = retraction(&mut analyzer, natural);
    let mut alone = analyzer.clone();
    assert!(taken(&mut alone, record));
    assert!(taken(
        &mut analyzer,
        "(rule (deduce (?x :app.k/w ?v)) (?x :c/f ?v))"
    ));
    assert!(taken(&mut analyzer, record));
    for write in [
        "(rule (deduce (?t :out/text* ?v)) (?t :app.k/w ?v))",
        "(rule (deduce (?t :out/text* ?v)) (?t :app.k/r {:a ?v}))",
        "(rule (?t :c/t! _) @name :app.c/x (?t :app.k/w ?v) (assert (?t :out/text* ?v)))",
    ] {
        for document in orders(&[&retract, write]) {
            let checked = check(&analyzer, &document);
            assert_eq!(checked.refusals().count(), 0, "{document}");
            let said = warned(checked.diagnostics());
            assert_eq!(said.as_deref(), Some("float"), "{document}");
        }
        let again = format!("{retract} {natural} {write}");
        let checked = check(&alone, &again);
        assert_eq!(checked.refusals().count(), 0, "{again}");
        let said = warned(checked.diagnostics());
        assert_eq!(said.as_deref(), Some("natural"), "{again}");
    }
    let write = "(rule (deduce (?t :out/s* ?v)) (?t :app.k/w ?v))";
    for document in orders(&[&retract, write]) {
        let checked = check(&analyzer, &document);
        assert_eq!(checked.refusals().count(), 0, "{document}");
        let said = warned(checked.diagnostics());
        assert_eq!(said.as_deref(), Some("float"), "{document}");
    }
    Ok(())
}

/// A rule kept is warned of at the retraction that leaves it nothing to
/// conclude, as the same rule written after the retraction is, whether it
/// reads the concept itself or through another. It is not warned of where a
/// definition left still fits, nor again at a later retraction.
#[dialog_common::test]
async fn it_warns_at_the_retraction_that_leaves_a_kept_rule_nothing() -> Result<()> {
    let text = "(rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))";
    let natural = "(rule (deduce (?x :app.k/w ?v)) (?x :c/n ?v))";
    let float = "(rule (deduce (?x :app.k/w ?v)) (?x :c/f ?v))";
    let record = "(rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/w ?v))";
    for write in [
        "(rule (deduce (?t :out/text* ?v)) (?t :app.k/w ?v))",
        "(rule (deduce (?t :out/text* ?v)) (?t :app.k/r {:a ?v}))",
        "(rule (?t :c/t! _) @name :app.c/x (?t :app.k/w ?v) (assert (?t :out/text* ?v)))",
    ] {
        let mut analyzer = claimed()?;
        let gone = retraction(&mut analyzer, text);
        let other = retraction(&mut analyzer, float);
        assert!(taken(&mut analyzer, natural));
        let apart = retraction(
            &mut analyzer,
            "(rule (deduce (?x :app.k/apart ?v)) (?x :c/n ?v))",
        );
        assert!(taken(&mut analyzer, record));
        let mut after = analyzer.clone();
        assert!(taken(&mut after, &other));
        assert!(taken(&mut analyzer, write));

        let fits = check(&analyzer, &other);
        assert_eq!(warned(fits.diagnostics()), None, "{write}: text still fits");
        analyzer.applied(&fits);
        let replaced = check(&analyzer, &format!("{gone} {text}"));
        assert_eq!(
            warned(replaced.diagnostics()),
            None,
            "{write}: defined again"
        );

        let checked = check(&analyzer, &gone);
        assert_eq!(checked.refusals().count(), 0, "{write}");
        let said = warned(checked.diagnostics());
        assert!(said.is_some(), "{write}: {:?}", checked.diagnostics());
        assert!(taken(&mut after, &gone));
        assert_eq!(
            said,
            warned(check(&after, write).diagnostics()),
            "{write}: as after the retraction"
        );

        analyzer.applied(&checked);
        let again = check(&analyzer, &apart);
        assert_eq!(warned(again.diagnostics()), None, "{write}: said once");
    }
    Ok(())
}

/// Every message that warns of a write no definition known fits, by the text
/// from the write on.
fn unmet(checked: &Checked) -> Vec<String> {
    let said = checked.diagnostics().iter().map(|said| &said.message);
    said.filter(|message| message.contains("known here bind as "))
        .cloned()
        .collect()
}

/// The warning at the retraction is the one the rule is given written after
/// it, word for word after what names the rule retracted: of a `deduce` and
/// of a `rule`, which keeps a number written with its type, into every
/// type of number and into text.
#[dialog_common::test]
async fn it_warns_at_a_retraction_as_after_it_whatever_type_is_written() -> Result<()> {
    let read = |claim: &str| format!("(rule (deduce (?x :app.k/w ?v)) (?x {claim} ?v))");
    let types = [
        (":c/n", ":out/natural*"),
        (":c/i", ":out/integer*"),
        (":c/f", ":out/float*"),
        (":c/t", ":out/text*"),
    ];
    let numbers = "(concept :c/i :the xyz.c/i :as integer) (concept :out/natural :the xyz.out/natural :as natural)
        (concept :out/float :the xyz.out/float :as float)";
    let mut warned = 0;
    for (gone, _) in types {
        for (left, _) in types.iter().filter(|(left, _)| *left != gone) {
            for (_, target) in types {
                for write in [
                    format!("(rule (deduce (?t {target} ?v)) (?t :app.k/w ?v))"),
                    // A type its author gives the read is no type the check
                    // gave it: the write is judged by it, before and after.
                    format!("(rule (deduce (?t {target} ?v)) (?t :app.k/w (integer ?v)))"),
                    format!("(rule (?t :app.k/w ?v) @name :app.c/x (assert (?t {target} ?v)))"),
                    format!(
                        "(rule (?t :c/t! _) @name :app.c/x (?t :app.k/w ?v) (assert (?t {target} ?v)))"
                    ),
                ] {
                    let mut analyzer = claimed()?;
                    assert!(taken(&mut analyzer, numbers));
                    let retract = retraction(&mut analyzer, &read(gone));
                    assert!(taken(&mut analyzer, &read(left)));
                    let mut after = analyzer.clone();
                    assert!(taken(&mut after, &retract));
                    let after = check(&after, &write);
                    let already = check(&analyzer, &write);
                    if already.refusals().next().is_some() || !unmet(&already).is_empty() {
                        continue;
                    }
                    analyzer.applied(&already);
                    if after.refusals().next().is_some() {
                        continue;
                    }
                    let at = check(&analyzer, &retract);
                    let bare: Vec<String> = unmet(&at)
                        .iter()
                        .map(|said| {
                            let (named, said) = said.split_once(": ").expect("names the rule");
                            assert!(
                                named.starts_with("a rule kept concludes less without deduce:")
                            );
                            said.to_string()
                        })
                        .collect();
                    assert_eq!(bare, unmet(&after), "{gone} beside {left}: {write}");
                    warned += bare.len();
                }
            }
        }
    }
    assert!(warned > 0);
    Ok(())
}

/// Of several definitions one document retracts, those that fitted the write
/// are named, and no other. A kept rule the document writes again is warned
/// of once, where it is written, in either order.
#[dialog_common::test]
async fn it_names_the_retraction_that_took_the_fitting_definition() -> Result<()> {
    let read = |claim: &str| format!("(rule (deduce (?x :app.k/w ?v)) (?x {claim} ?v))");
    let write = "(rule (deduce (?t :out/text* ?v)) (?t :app.k/w ?v))";
    let mut analyzer = claimed()?;
    let text = retraction(&mut analyzer, &read(":c/t"));
    let float = retraction(&mut analyzer, &read(":c/f"));
    assert!(taken(&mut analyzer, &read(":c/n")));
    assert!(taken(&mut analyzer, write));

    for both in [format!("{text} {float}"), format!("{float} {text}")] {
        let said = unmet(&check(&analyzer, &both));
        let entity = text.trim_start_matches("(uninstall ").trim_end_matches(')');
        assert_eq!(said.len(), 1, "{both}: {said:?}");
        assert!(said[0].contains(entity), "{both}: {said:?}");
    }
    for again in [
        format!("{text} {float} {write}"),
        format!("{write} {text} {float}"),
    ] {
        let said = unmet(&check(&analyzer, &again));
        assert_eq!(said.len(), 1, "{again}: {said:?}");
        assert!(!said[0].contains("a rule kept"), "{again}: {said:?}");
    }
    Ok(())
}

/// A kept rule that leaves out a case its target does not list is warned of at
/// the retraction that leaves it that case alone, as it is written after it. It
/// is not warned of at the one that takes the case away. So it is whichever
/// definition was saved first, in documents of their own or in one, and where
/// the rule is saved between them.
#[dialog_common::test]
async fn it_warns_at_the_retraction_that_leaves_only_cases_not_listed() -> Result<()> {
    let claims =
        "(concept :g/ok :the xyz.g/ok :as [:done :todo]) (concept :g/late :the xyz.g/late :as [:late])
        (concept :out/g :the xyz.out/g :as [:done :todo])";
    let listed = "(rule (deduce (?x :app.k/g ?v)) (?x :g/ok ?v))";
    let late = "(rule (deduce (?x :app.k/g ?v)) (?x :g/late ?v))";
    let write = "(rule (deduce (?t :out/g* ?v)) (?t :app.k/g ?v))";
    let mut both = claimed()?;
    assert!(taken(&mut both, claims));
    let gone_listed = retraction(&mut both.clone(), listed);
    let gone_late = retraction(&mut both.clone(), late);
    assert!(taken(&mut both, late));
    let after = unmet(&check(&both, write));
    assert_eq!(after.len(), 1, "{after:?}");

    for documents in [
        vec![listed.into(), late.into(), write.into()],
        vec![late.into(), listed.into(), write.into()],
        vec![listed.into(), write.into(), late.into()],
        vec![format!("{listed} {late}"), write.into()],
        vec![format!("{late} {listed}"), write.into()],
        vec![format!("{listed} {late} {write}")],
        vec![format!("{write} {late} {listed}")],
    ] {
        let mut analyzer = claimed()?;
        assert!(taken(&mut analyzer, claims));
        for document in &documents {
            assert!(taken(&mut analyzer, document), "{documents:?}");
        }
        let said = unmet(&check(&analyzer, &gone_listed));
        assert_eq!(said.len(), 1, "{documents:?}: {said:?}");
        assert!(said[0].ends_with(&after[0]), "{said:?} and {after:?}");
        let gone = check(&analyzer, &gone_late);
        assert_eq!(gone.diagnostics().len(), 0, "{:?}", gone.diagnostics());
    }
    Ok(())
}

/// How a premise opens that reads the relation `claim` declares, `:k/r`, by
/// its name in full, `:app.k/r `, and by the one the claim gives it, `:k/r `.
fn names(claim: &str) -> (String, String) {
    let named = claim.split(' ').nth(1).expect("a concept names a relation");
    (
        format!("{} ", named.replace(":k/", ":app.k/")),
        format!("{named} "),
    )
}

/// A retraction from a listing refused for a concept no claim is written for
/// says the claim to write, and the document is taken once each claim said
/// is written before it, as said. A deduction of the same read is taken with
/// the claims and without them, and concludes the same.
#[dialog_common::test]
async fn it_says_the_claim_that_has_a_listing_taken() -> Result<()> {
    let write = "(?t :app.k/r {:a ?v})";
    let retracts = |read: &str| {
        format!("(rule (?t :c/s! ?on) @name :app.c/x {read} (retract (?t :out/s* ?v)))")
    };
    let of_r = "(concept :k/r :the app.k/r :as {:a [:done :todo]})";
    let of_w = "(concept :k/w :the app.k/w :as [:done :todo])";
    for (concepts, write, claims) in [
        (
            "(rule (deduce (?x :app.k/r {:a ?v})) (?x :c/s ?v))",
            write,
            vec![of_r],
        ),
        (
            "(rule (deduce (?x :app.k/r {:a ?v})) (?x :c/s ?v))",
            "(?t :app.k/r {:a ?w}) (?v = ?w)",
            vec![of_r],
        ),
        // The members beside it keep the types they are read as.
        (
            "(rule (deduce (?x :app.k/r {:a ?v :n ?n :any ?any}))
               (?x :c/s ?v) (?x :c/n ?n) (?x :c/any ?any))",
            write,
            vec!["(concept :k/r :the app.k/r :as {:a [:done :todo] :any any :n natural})"],
        ),
        // Two definitions, each of some of the cases.
        (
            "(rule (deduce (?x :app.k/w ?v)) (?x :c/done ?v)) (rule (deduce (?x :app.k/w ?v)) (?x :c/s ?v))",
            "(?t :app.k/w ?v)",
            vec![of_w],
        ),
        // Through a chain: what the claimed concept reads of the other is read
        // by the cases.
        (
            "(rule (deduce (?x :app.k/c ?v)) (?x :c/s ?v)) (rule (deduce (?x :app.k/r {:a ?v})) (?x :app.k/c ?v))",
            write,
            vec![of_r],
        ),
    ] {
        let mut program = format!("{concepts} {}", retracts(write));
        let deduced = format!("{concepts} (rule (deduce (?t :out/s* ?v)) {write})");
        // Read by the name each claim gives.
        let claimed = claims.iter().fold(deduced.clone(), |program, claim| {
            let (full, named) = names(claim);
            format!("{claim} {}", program.replace(&full, &named))
        });
        for claim in claims {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTINGS).await?;
            notebook.submit(BESIDE).await?;
            let error = notebook.submit(&program).await.expect_err("no concept");
            assert!(
                matches!(error.downcast_ref::<Error>(), Some(Error::Unlisted(unlisted))
                    if unlisted.claim.as_deref() == Some(claim)),
                "{program}: {error:?}"
            );
            let said = format!(
                "no concept says the type of the relation ?v is read through: write one before its \
                 rule, `{claim}`"
            );
            assert!(format!("{error:#}").contains(&said), "{error:#}");
            // Read by the name the claim gives it.
            let (full, named) = names(claim);
            program = format!("{claim} {}", program.replace(&full, &named));
        }
        let mut notebook = Notebook::open().await?;
        notebook.submit(LISTINGS).await?;
        notebook.submit(BESIDE).await?;
        notebook
            .submit(&program)
            .await
            .map_err(|error| error.context(program.clone()))?;
        for program in [deduced, claimed] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(LISTINGS).await?;
            notebook.submit(BESIDE).await?;
            notebook
                .submit(&program)
                .await
                .map_err(|error| error.context(program.clone()))?;
            assert_eq!(
                notebook.submit("(select (?t :out/s* ?v))").await?.0,
                vec!["(c:1 :out/s* :done)"],
                "{program}"
            );
        }
    }
    // The example of the changelog.
    let example = "(concept :todo/state :the xyz.todo/state :as [:open :done])
        (concept :todo/shown :the xyz.todo/shown :as [:open :done])
        (rule (deduce (?t :app.todo/item {:state ?s})) (?t :todo/state ?s))
        (rule (?t :todo/state! ?on) @name :todo.x/hide (?t :app.todo/item {:state ?s})
          (retract (?t :todo/shown* ?s)))";
    let claim = "(concept :todo/item :the app.todo/item :as {:state [:open :done]})";
    let error = refused(example)?;
    assert!(
        matches!(&error, Some(Error::Unlisted(unlisted))
            if unlisted.claim.as_deref() == Some(claim)),
        "{error:?}"
    );
    let example = example.replace(":app.todo/item", ":todo/item");
    assert!(refused(&format!("{claim} {example}"))?.is_none());
    // No claim of the concept helps where a definition gives another case.
    let wide = "(rule (deduce (?x :app.k/r {:a ?v})) (?x :c/wide ?v))";
    let error = refused(&format!("{LISTINGS} {wide} {}", retracts(write)))?;
    assert!(
        matches!(&error, Some(Error::Unlisted(unlisted)) if unlisted.claim.is_none()),
        "{error:?}"
    );
    Ok(())
}

/// What the concepts of the test above read beside the listings.
const BESIDE: &str =
    "(concept :c/n :the xyz.c/n :as natural) (concept :c/any :the xyz.c/any :as any)
    (assert (c:1 :c/n 4)) (assert (c:1 :c/any 5))";

/// A write of what a concept no claim is written for binds, whole or a
/// member, is taken whichever of its definitions came first, one of a
/// record or one of a plain value: no shape of a definition refuses it.
#[dialog_common::test]
async fn it_refuses_no_write_by_the_shape_of_a_definition() -> Result<()> {
    let record = "(rule (deduce (?x :app.k/a {:m ?v})) (?x :c/s ?v))";
    let constant = "(rule (deduce (?x :app.k/a {:m 5})) (?x :c/s _))";
    let plain = "(rule (deduce (?x :app.k/a ?v)) (?x :c/t ?v))";
    let whole = "(rule (deduce (?t :out/t* ?v)) (?t :app.k/a ?v))";
    let member = "(rule (deduce (?t :out/t* ?v)) (?t :app.k/a {:m ?v}))";
    for (documents, write, expected) in [
        (vec![record], whole, "{:m [:done :todo]}"),
        (vec![constant], member, "natural"),
        (vec![plain], whole, "taken"),
        (vec![record, plain], whole, "taken"),
        (vec![plain, record], whole, "taken"),
    ] {
        assert_eq!(told(&documents, write)?, expected, "{documents:?} {write}");
    }
    Ok(())
}

/// A member read out of a value whose type is not said is of no type said
/// either, so a write of it into a listing is taken as a write of the value
/// is: of a claim of `any`, a member of one, and a concept.
#[dialog_common::test]
async fn it_takes_a_member_of_a_value_of_any_type_in_a_listing() -> Result<()> {
    let declared = "(concept :c/held :the xyz.c/held :as {:m any})
                    (rule (deduce (?x :app.k/a {:m ?v})) (?x :c/any ?v))";
    for read in [
        "(?t :c/any {:m ?v})",
        "(?t :c/held {:m {:n ?v}})",
        "(?t :app.k/a {:m {:n ?v}})",
    ] {
        let write = format!("(rule (deduce (?t :out/s* ?v)) {read})");
        assert_eq!(told(&[declared], &write)?, "taken", "{read}");
    }
    Ok(())
}

/// A number of a wider type than the claim written into takes is read as
/// one of that type, as a read of `any` is, and that is warned of; once a
/// claim says the concept's type, the write is refused, `Error::Mistyped`.
#[dialog_common::test]
async fn it_warns_of_a_number_a_narrower_type_may_change() -> Result<()> {
    let program = "(concept :c/wider :the xyz.c/wider :as natural) (concept :out/n :the xyz.out/n :as natural8)
                   (rule (deduce (?x :app.k/w ?v)) (?x :c/wider ?v)) (rule (deduce (?t :out/n ?v)) (?t :app.k/w ?v))";
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(program).await?;
    assert_eq!(warned(&said).as_deref(), Some("natural"), "{said:?}");
    assert!(
        said.iter()
            .any(|said| said.message.contains("which may be another number")),
        "{said:?}"
    );
    let program = program.replace(":app.k/w", ":k/w");
    let error = refused(&format!(
        "(concept :k/w :the app.k/w :as natural) {program}"
    ))?;
    assert!(
        matches!(&error, Some(Error::Mistyped(mistyped)) if mistyped.bound == "natural"),
        "{error:?}"
    );
    Ok(())
}

/// A value computed from a concept's, `coalesce`, is written into a type as
/// into `any`: its source is read as that type, so no value of another is
/// stored (`definition_types.rs`,
/// `it_stores_only_values_of_the_type_through_a_coalesce`).
#[dialog_common::test]
async fn it_takes_a_value_computed_from_a_concepts() -> Result<()> {
    let concept =
        "(concept :out/any :the xyz.out/any :as any) (rule (deduce (?x :app.k/w ?v)) (?x :c/t ?v))";
    let write = |target| {
        format!(
            r#"{concept} (rule (deduce (?t {target} ?v)) (?t :app.k/w ?u)
                 ({{:source ?u :fallback "none"}} coalesce ?v))"#
        )
    };
    assert!(refused(&write(":out/text*"))?.is_none());
    assert!(refused(&write(":out/any*"))?.is_none());
    Ok(())
}

/// A variable several premises tie to a value is each of what they tie it
/// to: a write of it is refused where a claim types any of them as what
/// does not fit, in either order. What a concept no claim is written for
/// binds is `any`, tied or concluded.
#[dialog_common::test]
async fn it_checks_each_value_a_variable_is_tied_to() -> Result<()> {
    let concepts =
        "(concept :out/n :the xyz.out/n :as natural) (concept :c/any :the xyz.c/any :as any)
                    (rule (deduce (?x :app.k/n ?v)) (?x :c/n ?v)) (rule (deduce (?x :app.k/m ?v)) (?x :c/n ?v))
                    (rule (deduce (?x :app.k/t ?v)) (?x :c/t ?v))";
    for (premises, direct, through) in [
        ("(?t :app.k/n ?a) (?t :app.k/m ?b)", true, true),
        ("(?t :app.k/n ?a) (?t :app.k/t ?b)", true, true),
        ("(?t :app.k/n ?a) (?t :c/t ?b)", false, true),
        ("(?t :app.k/n ?a) (?t :c/any ?b)", true, true),
        ("(?t :app.k/t ?a) (?t :c/any ?b)", true, true),
    ] {
        for ties in ["(?v = ?a) (?v = ?b)", "(?v = ?b) (?v = ?a)"] {
            let writes = format!("{concepts} (rule (deduce (?t :out/n* ?v)) {premises} {ties})");
            let concludes = format!(
                "{concepts} (rule (deduce (?t :app.k/tied ?v)) {premises} {ties})
                 (rule (deduce (?t :out/n* ?v)) (?t :app.k/tied ?v))"
            );
            for (text, taken) in [(writes, direct), (concludes, through)] {
                let error = refused(&text)?;
                let as_told = match taken {
                    true => error.is_none(),
                    false => matches!(&error, Some(Error::Mistyped(_))),
                };
                assert!(as_told, "{text}: {error:?}");
            }
        }
    }
    Ok(())
}

/// Two definitions whose member is one record, left out of the type of one
/// for its size, are a record between them, which no text is: a write of
/// it into one is warned of in every order, as beside either alone.
#[dialog_common::test]
async fn it_joins_a_record_left_out_with_the_record_it_is() -> Result<()> {
    let members = |name: &str, value: &str| -> String {
        let member = |at| format!(":{name}{at} {value} ");
        (0..33).map(member).collect()
    };
    let concepts = format!(
        "(rule (deduce (?x :app.k/a {{{}}})) (?x :c/s ?v)) (rule (deduce (?x :app.k/qa ?v)) (?x :app.k/a ?v))
         (rule (deduce (?x :app.k/z {{:z ?v}})) (?x :c/t ?v)) (rule (deduce (?x :app.k/qz ?v)) (?x :app.k/z ?v))
         (rule (deduce (?x :app.k/qs ?v)) (?x :c/s ?v))",
        members("m", "?v")
    );
    let head = format!("(?x :app.k/h {{:m ?v {}}})", members("n", "?u"));
    let big = format!("(rule (deduce {head}) (?x :app.k/qz ?v) (?x :app.k/qa ?u))");
    let small = format!("(rule (deduce {head}) (?x :app.k/qz ?v) (?x :c/n ?w) (?x :app.k/qs ?u))");
    let write = "(rule (deduce (?t :out/t* ?v)) (?t :app.k/h {:m ?v}))";
    for documents in [
        vec![&concepts, &big],
        vec![&concepts, &small],
        vec![&concepts, &big, &small],
        vec![&concepts, &small, &big],
    ] {
        let documents: Vec<&str> = documents.into_iter().map(String::as_str).collect();
        for documents in [documents.clone(), vec![&documents.join(" ")]] {
            let said = told(&documents, write)?;
            assert!(
                said.starts_with('{'),
                "{} documents: {said}",
                documents.len()
            );
        }
    }
    Ok(())
}
