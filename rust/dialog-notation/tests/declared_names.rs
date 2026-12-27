//! A name a claim declares, its relation's and each member's of its
//! record, is spelled as every declared name is (`syntax::unspelled`):
//! strict kebab-case, one word a part. What a replica already holds under
//! another spelling is read as before.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Update as _};
use dialog_notation::compiler::check;
use dialog_notation::syntax_rules::stored;
use dialog_notation::{Analyzer, Error};
use dialog_repository::helpers;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Each error of a check of `document`.
fn refused(document: &str) -> Result<Vec<Error>> {
    Ok(check(&Analyzer::new()?, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect())
}

/// Each spelling a claim's name and a member's may not have is refused at
/// the check, naming the name and the part of it that is wrong.
#[dialog_common::test]
async fn it_refuses_a_name_no_declared_name_is_spelled_as() -> Result<()> {
    let cases = [
        (
            "(claim :t/Todo :the demo.t/x :as text)",
            ":t/Todo",
            "`Todo` starts with `T`",
        ),
        (
            "(claim :T/todo :the demo.t/x :as text)",
            ":T/todo",
            "`T` starts with `T`",
        ),
        (
            "(claim :t/to_do :the demo.t/x :as text)",
            ":t/to_do",
            "`to_do` holds `_`",
        ),
        (
            "(claim :t/to--do :the demo.t/x :as text)",
            ":t/to--do",
            "`to--do` holds `--`",
        ),
        (
            "(claim :t/todo- :the demo.t/x :as text)",
            ":t/todo-",
            "`todo-` ends with `-`",
        ),
        (
            "(claim :t/a :the demo.t/a :as {:Bad text})",
            ":Bad",
            "`Bad` starts with `B`",
        ),
        (
            "(claim :t/a :the demo.t/a :as {:good text :to_do (option text)})",
            ":to_do",
            "`to_do` holds `_`",
        ),
        (
            "(claim :g/card :the demo.g/card :as {:tags* text})",
            ":tags*",
            "`tags*` holds `*`",
        ),
        // The short form, still read.
        (
            "(claim (:t/Todo text) :demo.t/x)",
            ":t/Todo",
            "`Todo` starts with `T`",
        ),
        (
            "(claim (:t/a {:Bad text}) :demo.t/a)",
            ":Bad",
            "`Bad` starts with `B`",
        ),
        // A name nothing claims: a view declares its own, and a rule may
        // not be told to claim one that is refused.
        (
            "(claim :t/x :the demo.t/x :as text) (view/html (?i :t/to--do [:b ?x]) (?i :t/x ?x))",
            ":t/to--do",
            "`to--do` holds `--`",
        ),
        (
            "(claim :t/x :the demo.t/x :as text) (view/html (?i :T/card [:b ?x]) (?i :t/x ?x))",
            ":T/card",
            "`T` starts with `T`",
        ),
        (
            "(claim :t/x :the demo.t/x :as text) (assert (?i :t/Bad ?x) (?i :t/x ?x))",
            ":t/Bad",
            "`Bad` starts with `B`",
        ),
        // A record a rule concludes with no claim to declare its members.
        (
            "(claim :t/x :the demo.t/x :as text) (assert (?i :demo.t/r {:Bad ?x}) (?i :t/x ?x))",
            ":Bad",
            "`Bad` starts with `B`",
        ),
        (
            "(claim :t/x :the demo.t/x :as text) (assert (?i :demo.t/r {:tag* ?x}) (?i :t/x ?x))",
            ":tag*",
            "`tag*` holds `*`",
        ),
    ];
    for (document, name, part) in cases {
        let errors = refused(document)?;
        assert!(
            matches!(errors.as_slice(), [Error::Unspelled(said, why)]
                if said == name && why.starts_with(part)),
            "{document}: {errors:?}"
        );
    }
    Ok(())
}

/// The names the rule takes, and a document refused writes nothing.
#[dialog_common::test]
async fn it_declares_the_names_the_rule_takes() -> Result<()> {
    for document in [
        "(claim :t/to-2do :the demo.t/x :as text)",
        "(claim :notebook/count-open :the demo.t/y :as {:made-at natural :v2 (option text)})",
        "(claim :t/tag :the demo.t/tag :as text)",
    ] {
        let errors = refused(document)?;
        assert!(errors.is_empty(), "{document}: {errors:?}");
    }
    let mut notebook = Notebook::open().await?;
    let document = "(claim :t/x :the demo.t/x :as text)
         (claim :t/Bad :the demo.t/bad :as text)
         (assert (x:1 :t/x \"beside\"))";
    let said = notebook
        .submit(document)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(matches!(said, Err(Ok(Error::Unspelled(..)))), "{said:?}");
    let (rows, _) = notebook
        .submit("(claim :t/x :the demo.t/x :as text) (select (?i :t/x ?x))")
        .await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// A record with members no claim may declare now, as an older release or
/// a peer stored it, is read through a claim typed `any`, by its member
/// too, and the reads beside it answer as before. A record holds a
/// member's name as a text, so the facts written here are the ones a
/// claim of `{:Bad text :tags* text}` kept.
#[dialog_common::test]
async fn it_reads_a_record_stored_with_such_members() -> Result<()> {
    const CLAIMS: &str = "(claim :t/x :the demo.t/x :as text) (claim :t/a :the demo.t/a :as any)";
    let mut notebook = Notebook::open().await?;
    let stored = r#"(assert (x:1 :t/a {"Bad" "x" "tags*" "y"})) (assert (x:1 :t/x "beside"))"#;
    notebook.submit(&format!("{CLAIMS} {stored}")).await?;
    for (select, row) in [
        (
            "(select (?i :t/a ?a))",
            r#"(x:1 :t/a {"Bad" "x" "tags*" "y"})"#,
        ),
        (
            "(select (?i :t/a {:Bad ?a}))",
            r#"(x:1 :t/a {"Bad" "x" "tags*" "y"})"#,
        ),
        ("(select (?i :t/x ?x))", r#"(x:1 :t/x "beside")"#),
    ] {
        let (rows, _) = notebook.submit(&format!("{CLAIMS} {select}")).await?;
        assert_eq!(rows, [row], "{select}");
    }
    Ok(())
}

/// An attribute may hold `--`, which a claim's name may not: a rule about
/// syntax that keeps what it finds under one is read as any other, in the
/// document that defines it and in one that finds it stored.
#[dialog_common::test]
async fn it_expands_by_a_relation_kept_under_an_attribute_no_claim_is_named_by() -> Result<()> {
    const CLAIMS: &str = "(claim :app/part :the demo.app/part--one :as any)
         (claim :app/z :the demo.app/z :as natural)";
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{CLAIMS}
             (assert (?f :app/part ?t) (?f :syntax-form `(app/one ?t)))
             (assert (?f :syntax-expansion* `(assert (?t :app/z 1)))
               (?f :app/part ?t) (?f :syntax-form `(app/one ?t)))
             (app/one x:1)"
        ))
        .await?;
    notebook.submit("(app/one x:2)").await?;
    let (rows, _) = notebook
        .submit(&format!("{CLAIMS} (select (?i :app/z ?z))"))
        .await?;
    assert_eq!(rows, ["(x:1 :app/z 1)", "(x:2 :app/z 1)"]);
    Ok(())
}

/// The rules about syntax of the next two tests, whose own claims are of a
/// name, and of a member, no document may declare.
const MISNAMED: [(&str, &str); 2] = [
    (
        "(deduce {:when   #{(?f :syntax-form `(app/greet ?who ?text))}
                  :assert #{(?f :syntax-expansion* `(assert (?who :app/to_do ?text)))}
                  :names  #{(claim :app/to_do :the demo.app/greeting :as text)}})",
        ":app/to_do",
    ),
    (
        "(deduce {:when   #{(?f :syntax-form `(app/card ?who ?text))}
                  :assert #{(?f :syntax-expansion* `(assert (?who :app/card {:Bad ?text})))}
                  :names  #{(claim :app/card :the demo.app/card :as {:Bad text})}})",
        ":Bad",
    ),
];

/// A peer's rule about syntax, stored with such a claim, goes on meaning what
/// it says: a form of it is expanded, and no name of the author's stands in
/// the way.
#[dialog_common::test]
async fn it_expands_by_a_stored_rule_whose_claims_are_named_otherwise() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let mut changes = Changes::new();
    for (rule, _) in MISNAMED {
        let rule = stored(&dialog_notation::parse(rule)?[0], &[])?;
        for (the, is) in rule.facts() {
            changes.record(the, rule.entity().clone(), is, Cardinality::Many);
        }
    }
    helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook
        .submit("(app/greet p:1 \"hi\") (app/card p:1 \"hi\")")
        .await?;
    let (mut rows, said) = notebook
        .submit(
            "(claim :app/greeting :the demo.app/greeting :as text)
             (claim :app/card :the demo.app/card :as any)
             (select (?p :app/greeting ?t)) (select (?p :app/card ?c))",
        )
        .await?;
    assert!(said.is_empty(), "{said:?}");
    rows.sort();
    assert_eq!(
        rows,
        [
            r#"(p:1 :app/card {"Bad" "hi"})"#,
            r#"(p:1 :app/greeting "hi")"#
        ]
    );
    Ok(())
}

/// A document may not define such a rule, whether the claim is the rule's own
/// or stands beside it, read whole or form by form, and is told of the
/// spelling. Nothing of it is stored.
#[dialog_common::test]
async fn it_refuses_a_rule_about_syntax_that_names_by_such_a_claim() -> Result<()> {
    let beside = "(claim :app/to_do :the demo.app/to-do :as text)
         (deduce {:when   #{(?f :syntax-form `(app/add ?w ?t))}
                  :assert #{(?f :syntax-expansion* `(assert (?w :app/to_do ?t)))}})";
    for (document, name) in MISNAMED.into_iter().chain([(beside, ":app/to_do")]) {
        let notebook = Notebook::open().await?;
        let analyzer = Analyzer::new()?;
        let (branch, env) = (&notebook.branch, &notebook.operator);
        let whole = dialog_notation::check(&analyzer, branch, document, env).await?;
        let by_form = dialog_notation::check_forms(&analyzer, branch, document, env).await?;
        for checked in [whole, by_form] {
            let refused: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
            assert!(
                !refused.is_empty()
                    && refused.iter().all(
                        |said| matches!(said, Some(Error::Unspelled(said, _)) if said == name)
                    ),
                "{document}: {refused:?}"
            );
            assert!(checked.steps().is_empty(), "{:?}", checked.steps());
        }
    }
    Ok(())
}

/// A relation written in full is spelled as an attribute is, and the error
/// names the part at fault, not the dots of its domain.
#[dialog_common::test]
async fn it_says_what_is_wrong_with_a_name_in_full() -> Result<()> {
    for document in [
        "(claim :demo.t/to_do :the demo.t/x :as text)",
        "(claim :t/x :the demo.t/x :as text) (assert (?i :demo.t/to_do ?x) (?i :t/x ?x))",
    ] {
        let errors = refused(document)?;
        assert!(
            matches!(errors.as_slice(), [Error::InvalidRelation(why)] if why.contains("to_do")),
            "{document}: {errors:?}"
        );
    }
    let starred = refused("(claim :demo.t/to--do* :the demo.t/x :as text)")?;
    assert!(
        matches!(starred.as_slice(), [Error::Refused(why)] if why.contains("in full")),
        "{starred:?}"
    );
    Ok(())
}

/// The members written in the head of a rule are what it declares. A record a
/// premise builds, and one inside a member, is a value, whose keys are free.
#[dialog_common::test]
async fn it_leaves_the_keys_of_a_value_free() -> Result<()> {
    for rule in [
        "(assert (?i :demo.t/r ?r) (?i :t/x ?x) (?r = {:Bad ?x}))",
        "(assert (?i :demo.t/r {:a {:Bad ?x}}) (?i :t/x ?x))",
        "(assert (i:1 :t/any {:Bad \"x\"}))",
    ] {
        let errors = refused(&format!(
            "(claim :t/x :the demo.t/x :as text) (claim :t/any :the demo.t/any :as any) {rule}"
        ))?;
        assert!(errors.is_empty(), "{rule}: {errors:?}");
    }
    Ok(())
}
