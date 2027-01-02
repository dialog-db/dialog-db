//! What a write is checked by: an attribute beside its facts that nothing
//! reads is refused (#1230), and a value read of a concept is judged by the
//! claim written for the concept, and as `any` where none is (#1165, #1295):
//! what its definitions bind it to is only warned of.

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Diagnostic, Error, Severity, Step};

#[path = "support/elects.rs"]
mod elects;
use elects::elects;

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
        4 => format!(
            "(concept :k/copy :the app.k/copy :as any) (rule (deduce (?t :k/copy ?x)) {attributes} (?t :a/title ?x))"
        ),
        5 => format!(
            "(concept :k/copy :the app.k/copy :as {{:x any}}) (rule (deduce (?t :k/copy {{:x ?x}})) {attributes} (?t :a/title ?x))"
        ),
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
        taken.push("(concept :k/copy :the app.k/copy :as any) (rule (deduce (?t :k/copy ?x)) (?t :a/title ?x))".into());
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
    let write = "(rule (deduce (?t :out/integer* ?v)) (?t :app-k/w ?v))";
    for (concepts, expected) in [
        (
            "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/v* ?v-each) (?v = (max ?v-each)))",
            5,
        ),
        (
            "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/v* _) (?x :c/v* ?v-each) (?v = (count ?v-each)))",
            2,
        ),
        (
            "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/n ?v))",
            4,
        ),
        (
            "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/n ?n) ({:of ?n :with 1} math-sum ?v))",
            5,
        ),
        (
            "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :k/first ?v)) (concept :k/first :the app.k/first :as any) (rule (deduce (?x :k/first ?v)) (?x :c/v* ?v-each) (?v = (min ?v-each)))",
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
             (concept :app-k/w :the app.k/w :as any)
             (rule (deduce (?x :app-k/w ?v)) (?x :c/v* ?v-each) (?v = (max ?v-each)))
             (rule (?x :c/at! ?y) @name :app.c/copy
               (?y :app-k/w ?v)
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
/// layer was stored as one that elects across every layer ([`elects`]).
#[dialog_common::test]
fn it_keeps_the_identity_of_a_rule_that_reads_a_concepts_value() -> Result<()> {
    assert_eq!(
        rules(&elects(
            CLAIMS,
            "(concept :concept-k/w :the concept.k/w :as any) (rule (deduce (?x :concept-k/w ?v)) (?x :c/v* ?v-each :in _) (?v = (max ?v-each)))
             (rule (deduce (?t :out/yes true)) (?t :concept-k/w ?v :in _) (?v > 1))
             (concept :k/f :the concept.k/f :as any)
             (rule (deduce (?x :k/f ?v)) (?x :c/f ?v :in _))
             (rule (deduce (?t :out/yes true)) (?t :k/f ?v :in _))
             (rule (deduce (?t :out/yes true)) (?t :k/f ?v :in _) (?v > 0.1))
             (concept :concept-k/r :the concept.k/r :as {:m any})
             (rule (deduce (?t :concept-k/r {:m ?v})) (?t :k/f ?v :in _))
             (rule (deduce (?t :out/yes true)) (?t :concept-k/r {:m ?v} :in _))
             (rule (?t :concept-k/r {:m ?v}) @name :app/e (assert (?t :out/yes true)))"
        ))?,
        vec![
            "deduce:1:6CbMAGh4uzXXSxSYQNcas4UwU8msETkKZ3qir88MmE2P",
            "deduce:1:6tReXCmEnNXLhcjJMGGznmLU9jrEPzuw6xeLDHNjQHUH",
            "deduce:1:9ihdKRTzNWUnqrsQwaiBXbY2iw3L7CCZr98NDyagsbp2",
            "deduce:1:BLKTvnBrQwELYaRZmfiCoo2p1fxuH9XiBcNNfhWzDod5",
            "deduce:1:E7B6RbwTED4L5yd12xiVRPyTszosqYpXaKuS6AeRf32X",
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
    (concept :c/s :the xyz.c/s :as #[:done :todo])
    (concept :c/again :the xyz.c/again :as #[:todo :done])
    (concept :c/done :the xyz.c/done :as #[:done])
    (concept :c/wide :the xyz.c/wide :as #[:done :huge])
    (concept :out/s :the xyz.out/s :as #[:done :todo])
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
    let of_w = "(concept :k/w :the app.k/w :as #[:done :todo])";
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
                "(concept :k/c :the app.k/c :as #[:done :todo])",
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
                "(concept :k/r :the app.k/r :as {:a #[:done :todo]})",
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
                "(concept :k/w :the app.k/w :as #[:done :todo])",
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

/// A plain concept gains a definition of another type after a record's
/// member is read from it, in a later document or from a peer: a select, a
/// rule and an effect that read the member find the new values too, and
/// the document that defined them installs again.
async fn reads_a_member_of_a_later_type<E: Writer>(
    mut notebook: Notebook<E>,
    peer: bool,
) -> Result<()> {
    let concepts =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/n ?v))
                    (concept :app-k/r :the app.k/r :as {:a any})
                    (rule (deduce (?x :app-k/r {:a ?v})) (?x :app-k/w ?v))";
    let later =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/t ?v))";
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
            "(rule (deduce (?t :out/derived ?a)) (?t :app-k/r {:a ?a}))
             (rule (?t :app-k/r {:a ?a}) @name :app/e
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
            "(select (?t :app-k/r {:a ?a}))",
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

/// The sets of definitions the verdicts of a write are compared over, each
/// a document of its own, and the read of what the last concept holds.
fn definition_sets() -> Vec<(Vec<&'static str>, &'static str)> {
    let done =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/done ?v))";
    let todo =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/s ?v))";
    let wide =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/wide ?v))";
    let natural =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/n ?v))";
    let text =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/t ?v))";
    let record = "(concept :app-k/r :the app.k/r :as {:a any}) (rule (deduce (?x :app-k/r {:a ?v})) (?x :app-k/w ?v))";
    let chain = "(concept :app-k/q :the app.k/q :as {:b any}) (rule (deduce (?x :app-k/q {:b ?v})) (?x :app-k/r {:a ?v}))";
    // Around: through itself, and through a type with no end.
    let again = "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :app-k/q {:b ?v}))";
    let endless =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :app-k/r ?v))";
    // A value two reads type, one of them of a concept of two types.
    let both = "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :k/p ?v) (?x :c/n ?v))";
    let one = "(concept :k/p :the app.k/p :as any) (rule (deduce (?x :k/p ?v)) (?x :c/t ?v))";
    let other = "(concept :k/p :the app.k/p :as any) (rule (deduce (?x :k/p ?v)) (?x :c/n ?v))";
    let (a, b) = ("(?t :app-k/r {:a ?v})", "(?t :app-k/q {:b ?v})");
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

/// A definition refused beside others that are kept, form by form, has no
/// part in what a write is told.
#[dialog_common::test]
async fn it_judges_a_write_without_a_refused_definition() -> Result<()> {
    let kept =
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/s ?v))";
    for refused in [
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/t ?v) (?v > ?unbound))",
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/t ?v) (?x :c/undeclared ?v))",
    ] {
        for text in [format!("{kept} {refused}"), format!("{refused} {kept}")] {
            let mut analyzer = claimed()?;
            let checked = check_forms(&analyzer, &text);
            analyzer.applied(&checked);
            assert!(checked.refusals().count() > 0, "{text}");
            let mut alone = claimed()?;
            assert!(taken(&mut alone, kept));
            let read = "(?t :app-k/w ?v)";
            assert_eq!(verdicts(&analyzer, read), verdicts(&alone, read), "{text}");
        }
    }
    Ok(())
}

/// The claims of the programs below.
const CASES: &str = "
    (concept :c/s :the xyz.c/s :as #[:done :todo])
    (concept :c/again :the xyz.c/again :as #[:todo :done])
    (concept :c/done :the xyz.c/done :as #[:done])
    (concept :c/wide :the xyz.c/wide :as #[:done :huge])
    (concept :c/n :the xyz.c/n :as natural)
    (concept :out/s :the xyz.out/s :as #[:done :todo])
    (concept :out/three :the xyz.out/three :as #[:done :huge :todo])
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

/// A concept defined only through itself holds nothing: no definition says
/// a type to warn of, and a write of it is taken.
#[dialog_common::test]
async fn it_takes_the_value_of_a_concept_defined_only_through_itself() -> Result<()> {
    for documents in [
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :app-k/w ?v))",
        "(concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :app-k/c ?v)) (concept :app-k/c :the app.k/c :as any) (rule (deduce (?x :app-k/c ?v)) (?x :app-k/w ?v))",
    ] {
        for target in [":out/t*", ":out/n*"] {
            let write = format!("(rule (deduce (?t {target} ?v)) (?t :app-k/w ?v))");
            assert_eq!(told(&[documents], &write)?, "taken", "{documents}");
        }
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
    ("s", "#[:done :todo]", entity),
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
        let greatest = match read.ends_with('*') {
            true => "?each) (?v = (max ?each)",
            false => "?v",
        };
        format!(
            "(rule (deduce (?x :k/w* ?v)) (?x :c/{read} ?v))
             (rule (deduce (?x :k/w-one ?v)) (?x :c/{read} {greatest}))"
        )
    };
    // A record of the value itself.
    let direct = |read: &str| {
        let greatest = match read.ends_with('*') {
            true => "?each) (?v = (max ?each)",
            false => "?v",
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
        "(rule (?x :c/go! ?y) @name :app.c/x (?y :k/w ?v) (assert (?y :out/t ?v)))",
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

/// A member read out of a value whose type is not said is of no type said
/// either, so a write of it into a listing is taken as a write of the value
/// is: of a claim of `any`, a member of one, and a concept.
#[dialog_common::test]
async fn it_takes_a_member_of_a_value_of_any_type_in_a_listing() -> Result<()> {
    let declared = "(concept :c/held :the xyz.c/held :as {:m any})
                    (concept :k/a :the app.k/a :as {:m any})
                    (rule (deduce (?x :k/a {:m ?v})) (?x :c/any ?v))";
    for read in [
        "(?t :c/any {:m ?v})",
        "(?t :c/held {:m {:n ?v}})",
        "(?t :k/a {:m {:n ?v}})",
    ] {
        let write = format!("(rule (deduce (?t :out/s* ?v)) {read})");
        assert_eq!(told(&[declared], &write)?, "taken", "{read}");
    }
    Ok(())
}

/// A value computed from a concept's, `coalesce`, is written into a type as
/// into `any`: its source is read as that type, so no value of another is
/// stored (`definition_types.rs`,
/// `it_stores_only_values_of_the_type_through_a_coalesce`).
#[dialog_common::test]
async fn it_takes_a_value_computed_from_a_concepts() -> Result<()> {
    let concept = "(concept :out/any :the xyz.out/any :as any) (concept :app-k/w :the app.k/w :as any) (rule (deduce (?x :app-k/w ?v)) (?x :c/t ?v))";
    let write = |target| {
        format!(
            r#"{concept} (rule (deduce (?t {target} ?v)) (?t :app-k/w ?u)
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
                    (concept :k/n :the app.k/n :as any)
                    (rule (deduce (?x :k/n ?v)) (?x :c/n ?v)) (concept :k/m :the app.k/m :as any) (rule (deduce (?x :k/m ?v)) (?x :c/n ?v))
                    (concept :k/t :the app.k/t :as any)
                    (rule (deduce (?x :k/t ?v)) (?x :c/t ?v))";
    for (premises, direct, through) in [
        ("(?t :k/n ?a) (?t :k/m ?b)", true, true),
        ("(?t :k/n ?a) (?t :k/t ?b)", true, true),
        ("(?t :k/n ?a) (?t :c/t ?b)", false, true),
        ("(?t :k/n ?a) (?t :c/any ?b)", true, true),
        ("(?t :k/t ?a) (?t :c/any ?b)", true, true),
    ] {
        for ties in ["(?v = ?a) (?v = ?b)", "(?v = ?b) (?v = ?a)"] {
            let writes = format!("{concepts} (rule (deduce (?t :out/n* ?v)) {premises} {ties})");
            let concludes = format!(
                "{concepts} (concept :k/tied :the app.k/tied :as any) (rule (deduce (?t :k/tied ?v)) {premises} {ties})
                 (rule (deduce (?t :out/n* ?v)) (?t :k/tied ?v))"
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
