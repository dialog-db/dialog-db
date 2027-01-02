//! `(max ?p)` and `(min ?p)` where `?p` is one of a listing's cases,
//! `#[:low :mid :high]`, are refused at the check: a listing means the same in
//! any order, so none of its cases is the greatest (#1195). They answered by
//! the names, `:mid` for that listing. What the refusal says to write is run
//! here too, and a rule a peer stored so is run as it stands.

// One writer commits at a time here, so no commit loses its branch's race.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Error, check_on};
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;

use session::Notebook;

const CLAIMS: &str = "(concept :t/level :the mx.t/level :as #[:low :mid :high])
    (concept :t/only :the mx.t/only :as #[:done])
    (concept :t/any :the mx.t/any :as entity)
    (concept :t/size :the mx.t/size :as natural)
    (concept :o/any :the mx.o/any :as any)
    (concept :o/pick :the mx.o/pick :as {:v any})
    (concept :o/ranked :the mx.o/ranked :as {:rank any :v any})
    (concept :o/case :the mx.o/case :as #[:low :mid])
    (concept :o/cased :the mx.o/cased :as {:n any :v #[:low :mid]})
    (concept :o/page :the mx.o/page :as {:html any})";

/// What the check of `document` after [`CLAIMS`] refuses, and whether it keeps
/// a step of it.
fn checked(document: &str) -> Result<(Vec<Error>, bool)> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    assert!(
        claims.diagnostics().is_empty(),
        "{:?}",
        claims.diagnostics()
    );
    analyzer.applied(&claims);
    let checked = check(&analyzer, document);
    let refused = checked.diagnostics().iter();
    let refused = refused.filter_map(|diagnostic| diagnostic.refusal.clone());
    Ok((refused.collect(), !checked.steps().is_empty()))
}

/// Every form that elects, in its head or in a premise, is refused alike, and
/// nothing of it is kept.
#[dialog_common::test]
fn it_refuses_the_greatest_of_a_listings_cases() -> Result<()> {
    for word in ["max", "min"] {
        for form in [
            "(?t :t/level* (max ?p))",
            "(query (deduce (my:row :my/row* {:t ?t :p ?p})) (?t :o/any* ?p) (?t :t/level* ?p-each) (?p = (max ?p-each)))",
            "(query (deduce (my:row :my/row* {:t ?t :any (max ?p)})) (?t :t/level* ?p))",
            "(rule (deduce (?t :o/any* ?p)) (?t :t/level* ?p-each) (?p = (max ?p-each)))",
            "(rule (deduce (?t :o/pick {:v ?p})) (?t :t/level* ?p-each) (?p = (max ?p-each)))",
            "(rule (deduce (?t :o/pick {:v (max ?p)})) (?t :t/level* ?p))",
            "(rule (deduce (?t :o/pick {:v (max ?p)})) (?t :t/any* (#[:low :mid] ?p)))",
            "(rule (deduce (?t :o/pick {:v (max ?q)})) (?t :t/level* ?p) (?q = ?p))",
            "(rule (deduce (?t :o/pick {:v (max ?p)})) (?t :t/any* ?p) (?t :t/level* ?p))",
            "(rule (deduce (?t :o/any* 1)) (?t :t/level* ?p) (?m = (max ?p)) (unless (?t :t/any* ?m)))",
            "(deduce {:when #{(?t :t/level* ?p-each) (?p = (max ?p-each))} :assert #{(?t :o/any* ?p)}})",
            "(deduce {:when #{(?t :t/size* ?n) (?t :t/level* ?p)} :assert #{(?t :o/pick {:v (max ?n :by ?p)})}})",
            "(rule (deduce (?t :o/ranked (max {:rank ?p :v ?n} :by ?p))) (?t :t/size* ?n) (?t :t/level* ?p))",
            // Into a claim that lists its cases, whatever it is read as.
            "(rule (deduce (?t :o/case (max ?p))) (?t :t/any* ?p))",
            "(rule (deduce (?t :o/case (max ?p :by ?p))) (?t :t/any* ?p))",
            "(rule (deduce (?t :o/case (max ?p :by ?q))) (?t :t/any* ?p) (?q = ?p))",
            "(rule (deduce (?t :o/cased {:v (max ?p)})) (?t :t/any* ?p))",
            "(rule (deduce (?t :o/cased (max {:n ?n :v ?p} :by ?p))) (?t :t/any* ?p) (?t :t/size* ?n))",
            "(deduce {:when #{(?t :t/any* ?p)} :assert #{(?t :o/case (max ?p))}})",
            "(rule (?t :t/any* _) @name :mx.app/pick (?t :t/level* ?p-each) (?p = (max ?p-each)) (assert (?t :o/any* ?p)))",
            "(view/html (?t :o/page [:p ?p]) (?t :t/level* ?p-each) (?p = (max ?p-each)))",
        ] {
            let form = form.replace("max", word);
            let (refused, kept) = checked(&form)?;
            assert!(
                matches!(refused.as_slice(), [Error::Unranked(said, _, _)] if said == word),
                "{form}: {refused:?}"
            );
            assert!(!kept, "{form}");
        }
    }
    let (refused, _) = checked("(?t :t/level* (max ?p))")?;
    let said = refused[0].to_string();
    assert!(said.contains("#[:low :mid :high]"), "{said}");
    assert!(said.contains("{:rank (max ?rank) :state ?p}"), "{said}");
    Ok(())
}

/// So is one over a listing the database holds the claim of, in a document that
/// does not write it.
#[dialog_common::test]
async fn it_refuses_the_greatest_case_of_a_stored_claim() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for (select, listed) in [
        ("(?t :t/level* (max ?p))", true),
        ("(?t :t/size* (max ?n))", false),
    ] {
        let fresh = Analyzer::new()?;
        let checked = check_on(&fresh, &notebook.branch, select, &notebook.operator).await?;
        let refused: Vec<_> = checked.refusals().map(|it| it.refusal.clone()).collect();
        match listed {
            true => assert!(
                matches!(refused.as_slice(), [Some(Error::Unranked(..))]),
                "{refused:?}"
            ),
            false => assert!(refused.is_empty(), "{refused:?}"),
        }
    }
    Ok(())
}

/// What has an order is elected as before: a number, an entity of no listing,
/// the one case of a listing, and a number beside a listing's case.
#[dialog_common::test]
fn it_takes_the_greatest_of_what_has_an_order() -> Result<()> {
    for form in [
        "(?t :t/size* (max ?n))",
        "(?t :t/any* (max ?e))",
        "(?t :t/only* (max ?p))",
        "(?t :t/level* ?p)",
        "(query (deduce (my:row :my/row* {:t ?t :p ?p})) (?t :t/level* ?p) (?t :t/size* ?n-each) (?n = (max ?n-each)))",
        "(rule (deduce (?t :o/pick {:v (max ?n)})) (?t :t/size* ?n) (?t :t/level* ?p))",
        "(deduce {:when #{(?t :t/size* ?n) (?t :t/level* ?p)} :assert #{(?t :o/pick (max {:v ?p} :by ?n))}})",
        "(rule (deduce (?t :o/ranked (max {:rank ?n :v ?p} :by ?n))) (?t :t/size* ?n) (?t :t/level* ?p))",
        // By a number, into a claim that lists its cases.
        "(rule (deduce (?t :o/case (max ?p :by ?n))) (?t :t/any* ?p) (?t :t/size* ?n))",
        "(rule (deduce (?t :o/cased (max {:n ?n :v ?p} :by ?n))) (?t :t/any* ?p) (?t :t/size* ?n))",
        "(rule (deduce (?t :o/any* 1)) (?t :t/size* ?n) (?m = (max ?n)) (unless (?t :t/any* ?m)))",
        // A case is only what the `unless` reads, and what is elected is any
        // entity.
        "(rule (deduce (?t :o/pick {:v (max ?e)})) (?t :t/any* ?e) (unless (?t :t/level* ?e)))",
    ] {
        let (refused, kept) = checked(form)?;
        assert!(refused.is_empty(), "{form}: {refused:?}");
        assert!(kept, "{form}");
    }
    Ok(())
}

/// What the refusal says to write: a number for each case, in a record of a
/// starred relation, and one rule that elects by the number. The first case
/// that holds is shown, whenever each was written, and the next one once it is
/// taken back; one asked anew and one kept answer alike.
#[dialog_common::test]
async fn it_elects_the_first_case_that_holds_by_a_number() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, told) = notebook
        .submit(
            "(concept :s/seeding :the mx.s/seeding :as boolean)
             (concept :s/held :the mx.s/held :as boolean)
             (concept :s/known :the mx.s/known :as boolean)
             (concept :s/case :the mx.s/case :as {:rank natural :state entity})
             (concept :s/picked :the mx.s/picked :as {:rank natural :state entity})
             (concept :s/state :the mx.s/state :as #[:seeding :held :remote])
             (rule (deduce (?s :s/case* {:rank 0 :state :seeding})) (?s :s/seeding true :in _))
             (rule (deduce (?s :s/case* {:rank 1 :state :held})) (?s :s/held true))
             (rule (deduce (?s :s/case* {:rank 2 :state :remote})) (?s :s/known true))
             (rule (deduce (?s :s/picked (min {:rank ?r :state ?c} :by ?r))) (?s :s/case* {:rank ?r :state ?c}))
             (rule (deduce (?s :s/state ?c)) (?s :s/picked {:state (#[:seeding :held :remote] ?c)}))",
        )
        .await?;
    assert!(told.is_empty(), "{told:?}");
    let select = "(?s :s/state ?c)";
    let query = notebook.select(select)?;
    let mut standing = Live::from(&notebook.branch).standing(query)?;
    for (write, shown) in [
        ("(assert (s:1 :s/seeding true :in :session))", "seeding"),
        ("(assert (s:1 :s/known true))", "seeding"),
        ("(assert (s:1 :s/held true))", "seeding"),
        ("(retract (s:1 :s/seeding true :in :session))", "held"),
        ("(retract (s:1 :s/held true))", "remote"),
        ("(assert (s:1 :s/held true))", "held"),
    ] {
        notebook.submit(write).await?;
        let expected = vec![format!("(s:1 :s/state :{shown})")];
        assert_eq!(notebook.submit(select).await?.0, expected, "{write}");
        if let Some(rows) = standing.poll(&notebook.operator).await? {
            let rows: Vec<String> = rows.iter().map(row::value).collect();
            assert_eq!(rows, expected, "live: {write}");
        }
    }
    Ok(())
}

/// A rule that elects among cases comes from a peer that claims them as
/// entities, which have the order of their names. It runs here as it does
/// there, where this replica claims a listing, and what else is read answers
/// as before; the same rule written here is refused.
#[dialog_common::test]
async fn it_runs_a_peers_rule_that_elects_by_the_names() -> Result<()> {
    let rule = "(rule (deduce (?t :o/pick {:v (max ?p)})) (?t :t/level* ?p))";
    let pick = "(concept :o/pick :the mx.o/pick :as {:v any})";
    let entities = format!("(concept :t/level :the mx.t/level :as entity) {pick}");
    let listing = format!("(concept :t/level :the mx.t/level :as #[:low :mid :high]) {pick}");
    let (mut peer, mut here) = Notebook::open_two().await?;
    peer.submit(&entities).await?;
    peer.submit(rule).await?;
    for level in ["low", "mid", "high"] {
        peer.submit(&format!("(assert (t:1 :t/level* :{level}))"))
            .await?;
    }
    here.branch
        .set_upstream(&peer.branch)
        .perform(&here.operator)
        .await?;
    here.branch
        .pull(Download::MinimalRanges)
        .perform(&here.operator)
        .await?;
    here.reopen(&[&listing])?;
    assert_eq!(
        here.submit("(?t :o/pick {:v ?p})").await?.0,
        ["(t:1 :o/pick {:v :mid})"]
    );
    assert_eq!(
        here.submit("(?t :t/level* ?p)").await?.0.len(),
        3,
        "the facts read as before"
    );
    let refused = here.submit(rule).await;
    let refused = refused
        .as_ref()
        .map_err(|error| error.downcast_ref::<Error>());
    assert!(
        matches!(refused, Err(Some(Error::Unranked(..)))),
        "{refused:?}"
    );
    Ok(())
}
