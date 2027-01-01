//! A rule that writes a variable into a claim that lists its cases concludes
//! those cases alone (#1257): what it reads may gain a case after the rule is
//! written, through a second claim of the attribute or a second definition of
//! a concept, here or from a peer, and it is not concluded.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = "(concept :c/s :the xyz.c/s :as #[:done :todo])
    (concept :c/wide :the xyz.c/wide :as #[:done :huge])
    (concept :out/s :the xyz.out/s :as #[:done :todo])
    (assert (c:1 :c/s :done))
    (assert (c:2 :c/wide :huge))";

/// What gives the rule's read a case its target does not list, and the rule.
const PROGRAMS: [(&str, &str); 2] = [
    (
        "(concept :c/other :the xyz.c/s :as #[:done :huge]) (assert (c:2 :c/other :huge))",
        "(rule (deduce (?t :out/s* ?v)) (?t :c/s ?v))",
    ),
    (
        "(concept :k/w :the app.k/w :as any) (rule (deduce (?x :k/w ?v)) (?x :c/wide ?v))",
        "(concept :k/w :the app.k/w :as any) (rule (deduce (?x :k/w ?v)) (?x :c/s ?v)) (rule (deduce (?t :out/s* ?v)) (?t :k/w ?v))",
    ),
];

const READ: &str = "(select (?t :out/s* ?v))";

/// Whichever comes first, the listed case alone is concluded.
#[dialog_common::test]
async fn it_concludes_no_case_its_target_does_not_list_in_any_order() -> Result<()> {
    let mut wrong = Vec::new();
    for (wider, rule) in PROGRAMS {
        for order in orders(&[wider, rule]) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            let mut said = Vec::new();
            for document in &order {
                if let Err(refused) = notebook.submitted(document).await {
                    said.push(format!("{refused:#}"));
                }
            }
            let rows = notebook.submitted(READ).await?.0;
            if rows != ["(c:1 :out/s* :done)"] || !said.is_empty() {
                wrong.push(format!("{order:?}: {rows:?} {said:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// As a peer: what widens the read comes by a sync, before the rule and
/// after it.
#[dialog_common::test]
async fn it_concludes_no_case_a_peer_widens_its_read_by() -> Result<()> {
    let mut wrong = Vec::new();
    for (wider, rule) in PROGRAMS {
        for first in [true, false] {
            let (mut here, mut peer) = Notebook::open_two().await?;
            peer.submit(CLAIMS).await?;
            peer.submit(wider).await?;
            here.submit(CLAIMS).await?;
            if first {
                here.submit(rule).await?;
            }
            here.branch
                .set_upstream(&peer.branch)
                .perform(&here.operator)
                .await?;
            here.branch
                .pull(dialog_repository::Download::MinimalRanges)
                .perform(&here.operator)
                .await?;
            if !first {
                here.submit(rule).await?;
            }
            let rows = here.submitted(READ).await?.0;
            if rows != ["(c:1 :out/s* :done)"] {
                wrong.push(format!("{rule}, the rule first: {first}: {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// However the value reaches the head, a case that a second claim of what is
/// read lists, and the target does not, is not concluded.
#[dialog_common::test]
async fn it_concludes_no_other_case_however_the_value_comes() -> Result<()> {
    let claims = "(concept :c/on :the xyz.c/on :as text)
        (concept :c/s :the xyz.c/s :as #[:done :todo]) (concept :c/other :the xyz.c/s :as #[:done :huge])
        (concept :c/r :the xyz.c/r :as {:m #[:done :todo]}) (concept :c/r2 :the xyz.c/r :as {:m #[:done :huge]})
        (concept :c/k :the xyz.c.k :as {text #[:done :todo]}) (concept :c/k2 :the xyz.c.k :as {text #[:done :huge]})
        (concept :c/many :the xyz.c/many :as any)
        (concept :c/any :the xyz.c/any :as any) (concept :c/list :the xyz.c/list :as any)
        (concept :c/none :the xyz.c/none :as #[:done :todo])
        (concept :out/s :the xyz.out/s :as #[:done :todo])";
    let facts = "(assert (c:1 :c/on \"a\")) (assert (c:2 :c/on \"a\"))
        (assert (c:1 :c/on! \"a\")) (assert (c:2 :c/on! \"a\"))
        (assert (c:1 :c/s :done)) (assert (c:2 :c/other :huge))
        (assert (c:1 :c/many* :done)) (assert (c:2 :c/many* :huge))
        (assert (c:1 :c/any {:m :done})) (assert (c:2 :c/any {:m :huge}))
        (assert (c:1 :c/list [\"x\" :done])) (assert (c:2 :c/list [\"x\" :huge]))
        (assert (c:1 :c/r {:m :done})) (assert (c:2 :c/r2 {:m :huge}))
        (assert (c:1 :c/k* {\"a\" :done})) (assert (c:2 :c/k2* {\"a\" :huge}))";
    let mut wrong = Vec::new();
    for read in [
        "(?t :c/s ?v)",
        "(?t :c/s ?w) (?v = ?w)",
        "(?t :c/many* ?v-each) (?v = (max ?v-each))",
        "(?t :c/r {:m ?v})",
        "(?t :c/r ?r) (?r = {:m ?v})",
        "(?t :c/r ?r) ({:m ?w} = ?r) (?w = ?v)",
        "(?t :c/k* {\"a\" ?v})",
        "(?t :c/k* {?k ?v})",
        "(?t :c/s ?u) ({:source ?u :fallback :done} coalesce ?v)",
        "(?t :c/none (option ?u)) (?t :c/s ?f) ({:source ?u :fallback ?f} coalesce ?v)",
        "(?t :c/none (option ?u)) (?t :c/s ?f) ({:source ?u :fallback ?f} coalesce ?w) (?w = ?v)",
        "(?t :c/any ?r) (?r = {:m ?v})",
        "(?t :c/list ?r) (?r = [\"x\" ?v])",
        "(?t :c/list [\"x\" ?v])",
    ] {
        for rule in [
            "(rule (deduce (?t :out/s* ?v)) (?t :c/on ?on) READ)",
            "(rule (?t :c/on! ?on) @name :xyz.app/e READ (assert (?t :out/s* ?v)))",
        ] {
            let rule = rule.replace("READ", read);
            let mut notebook = Notebook::open().await?;
            notebook.submit(claims).await?;
            let said = notebook.submitted(&rule).await;
            notebook.submit(facts).await?;
            let rows = notebook.submitted(READ).await?.0;
            if rows != ["(c:1 :out/s* :done)"] {
                let said = said
                    .map(|(_, said)| said.len())
                    .map_err(|e| format!("{e:#}"));
                wrong.push(format!("{rule}: {rows:?} {said:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// A rule stored before its read was guarded says no case of its target, so
/// the upgrade of rules has nothing to go by and leaves it, and it answers as
/// it did. Its source submitted again is a second rule beside it, until the
/// first is retracted.
#[dialog_common::test]
async fn it_leaves_a_rule_stored_unguarded_until_it_is_retracted() -> Result<()> {
    let rule = "(rule (deduce (?t :out/s* ?v)) (?t :c/s ?v))";
    // A listing answers its own cases, so what the rules conclude is read
    // through a concept that takes any value.
    const EVERY: &str = "(select (?t :out/every* ?v))";
    let sources = "(concept :c/s :the xyz.c/s :as #[:done :todo]) (concept :c/other :the xyz.c/s :as #[:done :huge])";
    let both = ["(c:1 :out/every* :done)", "(c:2 :out/every* :huge)"];
    for upgrade in [false, true] {
        // Under claims that list nothing the rule is stored as one of the
        // listings was before.
        let before = "(concept :c/s :the xyz.c/s :as entity)
            (concept :c/other :the xyz.c/s :as #[:done :huge])
            (concept :out/s :the xyz.out/s :as entity)";
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{before} {rule}")).await?;
        notebook
            .submit("(assert (c:1 :c/s :done)) (assert (c:2 :c/other :huge))")
            .await?;
        let stored = check(&Analyzer::new()?, &format!("{before} {rule}"))
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .context("the document holds a rule")?;
        if upgrade {
            let upgraded = notebook
                .branch
                .migrate()
                .perform(&notebook.operator)
                .await?
                .rules;
            assert!(upgraded.reinstalled.is_empty(), "{upgraded:?}");
        }
        notebook.reopen(&[sources])?;
        notebook
            .submit(&format!(
                "(concept :out/s :the xyz.out/s :as #[:done :todo]) {rule}"
            ))
            .await?;
        notebook
            .submit("(concept :out/every :the xyz.out/s :as any)")
            .await?;
        let mut rows = notebook.submitted(EVERY).await?.0;
        rows.sort();
        assert_eq!(rows, both, "beside the one stored, upgraded {upgrade}");
        notebook.submit(&format!("(uninstall {stored})")).await?;
        let rows = notebook.submitted(EVERY).await?.0;
        assert_eq!(rows, both[..1], "alone, upgraded {upgrade}");
    }
    Ok(())
}

/// An unlisted case under the source of a `coalesce` counts as missing, as a
/// text under a `natural` does: the fallback is concluded for it, whichever
/// way round the premises are.
#[dialog_common::test]
async fn it_gives_the_fallback_for_a_case_its_target_does_not_list() -> Result<()> {
    let premises = [
        "(?t :c/s (option ?u))",
        "({:source ?u :fallback :todo} coalesce ?v)",
    ];
    for order in orders(&premises) {
        for rule in [
            "(rule (deduce (?t :out/s* ?v)) (?t :c/on _) READ)",
            "(rule (?t :c/on! _) @name :xyz.app/e READ (assert (?t :out/s* ?v)))",
        ] {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(
                    "(concept :c/on :the xyz.c/on :as text) (concept :c/s :the xyz.c/s :as #[:done :todo])
                     (concept :c/other :the xyz.c/s :as #[:done :huge])
                     (concept :out/s :the xyz.out/s :as #[:done :todo])",
                )
                .await?;
            notebook
                .submit(&rule.replace("READ", &order.join(" ")))
                .await?;
            notebook
                .submit(
                    "(assert (c:1 :c/s :done)) (assert (c:2 :c/other :huge))
                     (assert (c:1 :c/on \"a\")) (assert (c:2 :c/on \"a\")) (assert (c:3 :c/on \"a\"))
                     (assert (c:1 :c/on! \"a\")) (assert (c:2 :c/on! \"a\")) (assert (c:3 :c/on! \"a\"))",
                )
                .await?;
            let mut rows = notebook.submitted(READ).await?.0;
            rows.sort();
            assert_eq!(
                rows,
                [
                    "(c:1 :out/s* :done)",
                    "(c:2 :out/s* :todo)",
                    "(c:3 :out/s* :todo)"
                ],
                "{rule} {order:?}"
            );
        }
    }
    Ok(())
}
