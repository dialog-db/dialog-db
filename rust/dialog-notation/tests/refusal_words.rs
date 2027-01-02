//! What a refusal says, for texts whose refusal quoted the engine's own form,
//! named a step of our plan, or said no more than that something is missing.
//! Each says what to write, and what it says to write is accepted.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Analyzer;
use dialog_notation::compiler::check;

const CLAIMS: &str = r#"
    (concept :p/name :the app.p/name :as text)
    (concept :p/nick :the app.p/nick :as (option text))
    (concept :p/age :the app.p/age :as integer)
    (concept :p/team :the app.p/team :as entity)
    (concept :p/note :the app.p/note :as any)
    (concept :p/shop :the app.p/shop :as {:name text})
    (concept :p/phone :the app.p.phone :as {text text})
    (concept :o/one :the app.o/one :as any)
    (concept :o/page :the app.o/page :as {:html any})"#;

/// What the check of `document` after [`CLAIMS`] says, each refusal.
fn said(document: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    assert!(claims.refusals().next().is_none());
    analyzer.applied(&claims);
    let checked = check(&analyzer, document);
    Ok(checked.refusals().map(|it| it.message.clone()).collect())
}

/// Each text, a part of what its refusal says, and a text that does what it
/// says to do.
#[dialog_common::test]
fn it_says_what_to_write() -> Result<()> {
    let cases = [
        (
            "(query (deduce (my:row :my/row* {:n ?n})) (?p :p/name ?n) (?n starts-with \"A\"))",
            "write `({:text ?n :pattern \"A*\"} text-like _)`",
            "(query (deduce (my:row :my/row* {:n ?n})) (?p :p/name ?n) ({:text ?n :pattern \"A*\"} text-like _))",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :p/name _) (unless (?p :p/nick (option ?k))))",
            "`(option ?k)` under `unless`",
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :p/name _) (unless (?p :p/nick _)))",
        ),
        (
            "(rule (deduce (?p :o/one 1)) (?p :p/name _) (unless (?p :p/nick (option ?k))))",
            "or `_` for any value",
            "(rule (deduce (?p :o/one 1)) (?p :p/name _) (unless (?p :p/nick _)))",
        ),
        (
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :p/name _) (unless (unless (?p :p/nick _))))",
            "write `(?p :p/nick _)` as a condition",
            "(query (deduce (my:row :my/row* {:p ?p})) (?p :p/name _) (?p :p/nick _))",
        ),
        (
            "(rule (deduce (?p :o/one 1)) (?p :p/name _) (unless (unless (?p :p/nick _))))",
            "write `(?p :p/nick _)` as a condition",
            "(rule (deduce (?p :o/one 1)) (?p :p/name _) (?p :p/nick _))",
        ),
        (
            "(retract (ada: :p/nick (option _)))",
            "write `_`, which takes what is there",
            "(retract (ada: :p/nick _))",
        ),
        (
            "(assert (ada: :p/note {:a _}))",
            "`_` is no value to store",
            "(assert (ada: :p/note {:a 1}))",
        ),
        (
            "(assert (ada: :p/note {:a ?x}))",
            "nothing says what ?x is",
            "(rule (?it :p/age ?x) (assert (?it :p/note {:a ?x})))",
        ),
        (
            "(retract (ada: :p/note {:a _}))",
            "or `_` in place of the whole value",
            "(retract (ada: :p/note _))",
        ),
        (
            "(:p/name \"Ada\")",
            "write the entity it is about",
            "(?it :p/name \"Ada\")",
        ),
        (
            "(query (deduce (my:row :my/row* {:n (count 1)})) (?p :p/name _))",
            "a variable, `(count ?x)`",
            "(query (deduce (my:row :my/row* {:n (count ?p)})) (?p :p/name _))",
        ),
        (
            "(rule (deduce (?t :o/one (max 1))) (?p :p/team ?t))",
            "a variable, `(max ?x)`",
            "(rule (deduce (?t :o/one (max ?a))) (?p :p/team ?t) (?p :p/age ?a))",
        ),
        (
            "(view/html (?t :o/page [:p (max ?a)]) (?p :p/team ?t) (?p :p/age ?a))",
            "`(?all = (max ?a))`, and show `?all`",
            "(view/html (?t :o/page [:p ?all]) (?p :p/team ?t) (?p :p/age ?a) (?all = (max ?a)))",
        ),
        (
            "(concept :p/x :the :app.p/x :as text)",
            "`:the app.p/x`",
            "(concept :p/x :the app.p/x :as text)",
        ),
        (
            "(query (deduce (my:row :my/row* {:n ?n})) (?p :p/name ?n) (?p :p/phone _))",
            "`{_ _}` is any",
            "(query (deduce (my:row :my/row* {:n ?n})) (?p :p/name ?n) (?p :p/phone {_ _}))",
        ),
        (
            "(?p :p/name ?n :in session)",
            "write `:in :session`",
            "(?p :p/name ?n :in :session)",
        ),
        (
            "(assert (ada: :p/name \"Ada\" :in session))",
            "write `:in :session`",
            "(assert (ada: :p/name \"Ada\" :in :session))",
        ),
        (
            "(rule (deduce (?p :o/one* {?n ?a})) (?p :p/name ?n) (?p :p/age ?a))",
            "write a list, `[?a ?b]`",
            "(rule (deduce (?p :o/one* [?n ?a])) (?p :p/name ?n) (?p :p/age ?a))",
        ),
        (
            "(?f :syntax-form ?x)",
            "what a rule about syntax reads",
            "(?f :p/note ?x)",
        ),
        (
            "(rule (deduce (?p :o/one ?f)) (?p :p/shop {:floor ?f}))",
            "has the member `:floor`, which is none of the record's: `:name`",
            "(rule (deduce (?p :o/one ?f)) (?p :p/shop {:name ?f}))",
        ),
        (
            "(rule (deduce (?p :o/one ?r)) (?p :p/name _) (?l = [1 2]) (?l math-sum ?r))",
            "no list is a number",
            "(rule (deduce (?p :o/one ?r)) (?p :p/name _) ([1 2] math-sum ?r))",
        ),
        (
            "(rule (deduce (?p :o/one ?r)) (?p :p/name ?n) (?p :p/age ?a) \
             ([?n ?a] text-concatenate ?r))",
            "?a is a text in one place and a number in another, and no value is both",
            "(rule (deduce (?p :o/one ?r)) (?p :p/name ?n) \
             ([?n ?n] text-concatenate ?r))",
        ),
        (
            "(rule (deduce (?t :my/size ?c)) (?p :p/team ?t) (?c = (count ?p)))",
            "(?t :my/size (count ?p)) concludes `:my/size`",
            "(concept :my/size :the app.my/size :as natural) \
             (rule (deduce (?t :my/size ?c)) (_ :p/team ?t) (?p :p/team ?t) (?c = (count ?p)))",
        ),
        (
            "(view/html (?p :o/page [:p {:z 1 ... ?r}]) (?p :p/note ?r))",
            "name it among the conditions, `(?all = {:z 1 ... ?r})`",
            "(view/html (?p :o/page [:p ?all]) (?p :p/note ?r) (?all = {:z 1 ... ?r}))",
        ),
    ];
    let mut wrong = Vec::new();
    for (document, part, instead) in cases {
        let refused = said(document)?;
        if !matches!(refused.as_slice(), [said] if said.contains(part)) {
            wrong.push(format!("{document}: {refused:?}"));
        }
        let refused = said(instead)?;
        if !refused.is_empty() {
            wrong.push(format!("{document}: instead {instead}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
