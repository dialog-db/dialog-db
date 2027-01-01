//! Rules whose stored body says what their author wrote, where a body made
//! of what they compile to said another rule or none: a `/` in the name of a
//! variable, one constant written to two number types, and a fact that may be
//! missing written to a relation the rule reads. Each is saved, read again on
//! a second replica, and answers there.

#![allow(deprecated)]

use anyhow::Result;
use dialog_query::rule::DeduceDescriptor;
use serde_json::json;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/replicas.rs"]
mod replicas;
use replicas::{Env, Origin};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "
    (concept :c/v :the xyz.c/v :as integer)
    (concept :c/t :the xyz.c/t :as text)
    (concept :c/a :the xyz.c/a :as text)
    (concept :c/g :the xyz.c/g :as text)
    (concept :o/i :the xyz.o/i :as integer)
    (concept :o/n :the xyz.o/n :as natural)
    (concept :o/b :the xyz.o/b :as text)
    (concept :rule/error :the dialog.rule/error :as text)
    (concept :rule/invalid :the dialog.rule/invalid :as text)
    (concept :rule/quarantined :the dialog.rule/quarantined :as text)";

/// What `select` answers on `replica`, where no rule is set aside.
async fn answers(replica: &mut Notebook<Env>, select: &str) -> Result<Vec<String>> {
    for aside in ["error", "invalid", "quarantined"] {
        let select = format!("(select (?r :rule/{aside}* ?why))");
        let said = replica.submit(&select).await?.0;
        assert_eq!(said, Vec::<String>::new(), "{aside}");
    }
    let mut rows = replica.submit(select).await?.0;
    rows.sort();
    Ok(rows)
}

/// The replica that pulls what `origin` holds, told the claims.
async fn pulled(origin: &Origin) -> Result<Notebook<Env>> {
    let (env, branch) = origin.replica().await?;
    let mut replica = Notebook::on(env, branch)?;
    replica.submit(CLAIMS).await?;
    Ok(replica)
}

#[dialog_common::test]
async fn it_keeps_a_rule_whose_variable_has_a_slash_in_its_name() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    author.submit(CLAIMS).await?;
    author
        .submit("(rule (deduce (?e :o/i ?a/b)) (?e :c/v ?a/b)) (assert (e:1 :c/v 7))")
        .await?;
    let mut replica = pulled(&origin).await?;
    let read = "(select (?e :o/i ?v))";
    assert_eq!(answers(&mut replica, read).await?, ["(e:1 :o/i 7)"]);
    // What is written after is concluded too.
    replica.submit("(assert (e:2 :c/v 8))").await?;
    assert_eq!(
        answers(&mut replica, read).await?,
        ["(e:1 :o/i 7)", "(e:2 :o/i 8)"]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_that_writes_one_constant_to_two_number_types() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    author.submit(CLAIMS).await?;
    author
        .submit(
            "(induce {:when #{(?e :c/t ?t) (?v = 2)}
                      :assert #{(?e :o/n ?v) (?e :o/i ?v)}})",
        )
        .await?;
    author.submit(r#"(assert (e:1 :c/t "a"))"#).await?;
    let mut replica = pulled(&origin).await?;
    replica.submit(r#"(assert (e:2 :c/t "b"))"#).await?;
    for relation in ["o/n", "o/i"] {
        assert_eq!(
            answers(&mut replica, &format!("(select (?e :{relation} ?v))")).await?,
            [
                format!("(e:1 :{relation} 2)"),
                format!("(e:2 :{relation} 2)")
            ]
        );
    }
    Ok(())
}

/// The commit took this one before, and every read then set it aside for a
/// cycle that it does not close.
#[dialog_common::test]
async fn it_keeps_a_rule_that_may_write_the_relation_it_reads() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [
            { "attribute": { "the": "xyz.o/b" }, "of": var("e"), "is": var("x") },
            { "attribute": { "the": "xyz.c/a" }, "of": var("e"), "is": var("x"),
              "optional": true }
        ],
        "when": [{
            "assert": { "with": { "f": { "the": "xyz.c/a" }, "g": { "the": "xyz.c/g" } } },
            "where": { "this": var("e"), "g": var("x") }
        }]
    }))?;
    let origin = Origin::new().await?;
    let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
    author.submit(CLAIMS).await?;
    let saved = origin.branch.transaction().assert(rule.compile()?);
    saved.commit().publish().perform(&origin.writer).await?;
    author
        .submit(r#"(assert (e:1 :c/a "a")) (assert (e:1 :c/g "g")) (assert (e:2 :c/g "h"))"#)
        .await?;
    let mut replica = pulled(&origin).await?;
    assert_eq!(
        answers(&mut replica, "(select (?e :o/b ?v))").await?,
        [r#"(e:1 :o/b "g")"#]
    );
    Ok(())
}
