//! Mistakes of who writes the notation for the first time, or knows an older
//! release or another language: what each is refused with says the line to
//! write, and that line is accepted.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Analyzer;
use dialog_notation::compiler::check;

const CONCEPTS: &str = "(concept :person/name :the app.person/name :as text)
    (concept :person/age :the app.person/age :as natural)
    (concept :person/label :the app.person/label :as text)
    (concept :person/rename :the app.person/rename :as {:of entity :name text})
    (concept :show/card :the app.show/card :as any)
    (concept :todo/done :the app.todo/done :as boolean)
    (concept :todo/finish :the app.todo/finish :as {:todo entity})";

/// What the check of `document`, after [`CONCEPTS`], refuses.
fn said(document: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let declared = check(&analyzer, CONCEPTS);
    assert_eq!(declared.refusals().next(), None);
    analyzer.applied(&declared);
    let checked = check(&analyzer, document);
    Ok(checked.refusals().map(|it| it.message.clone()).collect())
}

/// Each mistake, what its one refusal says, and the text it leads to.
#[dialog_common::test]
fn it_leads_a_mistake_to_the_line_to_write() -> Result<()> {
    let cases = [
        // Words of an older release.
        (
            "(claim :pet/name :the app.pet/name :as text)",
            "nothing defines `claim`: a relation is declared by `concept`",
            "(concept :pet/name :the app.pet/name :as text)",
        ),
        (
            "(effect (_ :todo/finish! {:todo ?t}) (assert (?t :todo/done true)))",
            "`(rule (_ :todo/finish! {:todo ?t}) (assert (?t :todo/done true)))`",
            "(rule (_ :todo/finish! {:todo ?t}) (assert (?t :todo/done true)))",
        ),
        // Words of another language.
        (
            "(query (deduce (?p :my/n ?n)) (?p :person/name ?n) (not (?p :person/age _)))",
            "nothing defines `not`: what must not hold stands in `unless`",
            "(query (deduce (?p :my/n ?n)) (?p :person/name ?n) (unless (?p :person/age _)))",
        ),
        (
            "(query (deduce (?p :my/n ?n)) (and (?p :person/name ?n) (?p :person/age _)))",
            "nothing defines `and`: conditions stand one after another",
            "(query (deduce (?p :my/n ?n)) (?p :person/name ?n) (?p :person/age _))",
        ),
        (
            "(query (deduce (?p :my/n* ?n)) (or (?p :person/name ?n) (?p :person/label ?n)))",
            "nothing defines `or`: write a rule for each case",
            "(concept :person/called :the app.person/called :as text)
             (rule (deduce (?p :person/called* ?n)) (?p :person/name ?n))
             (rule (deduce (?p :person/called* ?n)) (?p :person/label ?n))
             (query (deduce (?p :my/n* ?n)) (?p :person/called* ?n))",
        ),
        (
            "(query (deduce (?p :my/n ?n)) (?p :person/age ?n) (> ?n 18))",
            "nothing defines `>`: it stands between what it compares, `(?n > 18)`",
            "(query (deduce (?p :my/n ?n)) (?p :person/age ?n) (?n > 18))",
        ),
        (
            "(view (?p :show/card [:p ?n]) (?p :person/name ?n))",
            "nothing defines `view`: a view is written with `view/html`",
            "(view/html (?p :show/card [:p ?n]) (?p :person/name ?n))",
        ),
        (
            "(concept :pet/name :the app.pet/name :as string)",
            "string is no type: did you mean `text`?",
            "(concept :pet/name :the app.pet/name :as text)",
        ),
        (
            "(concept :pet/age :the app.pet/age :as intger)",
            "intger is no type: did you mean `integer`?",
            "(concept :pet/age :the app.pet/age :as integer)",
        ),
        // A misspelled word within a rule.
        (
            "(rule (deduc (?p :person/label ?n)) (?p :person/name ?n))",
            "nothing defines `deduc`: did you mean `deduce`?",
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n))",
        ),
        (
            "(rule (_ :person/rename! {:of ?p :name ?n}) (asert (?p :person/name ?n)))",
            "nothing defines `asert`: did you mean `assert`?",
            "(rule (_ :person/rename! {:of ?p :name ?n}) (assert (?p :person/name ?n)))",
        ),
        // A colon or a quote forgotten, or one of another kind.
        (
            "(assert (person:1 person/name \"Ann\"))",
            "`person/name` is no relation: one is written with a colon, `:person/name`",
            "(assert (person:1 :person/name \"Ann\"))",
        ),
        (
            "(query (deduce (?p :my/n ?n)) (?p person/name ?n))",
            "a relation is written with a colon, `:person/name`",
            "(query (deduce (?p :my/n ?n)) (?p :person/name ?n))",
        ),
        (
            "(assert (alice :person/name \"Ann\"))",
            "`alice` is no entity: one is written `person:alice`",
            "(assert (person:alice :person/name \"Ann\"))",
        ),
        (
            "(query (deduce (person:alice :my/n ?n)) (alice :person/name ?n))",
            "a fact begins with its entity, `person:alice`",
            "(query (deduce (person:alice :my/n ?n)) (person:alice :person/name ?n))",
        ),
        (
            "(assert (person:1 :person/name 'Ann'))",
            "text stands in double quotes",
            "(assert (person:1 :person/name \"Ann\"))",
        ),
        // A concept without the attribute it keeps its facts under.
        (
            "(concept :pet/name :as text)",
            "`:the domain.name/name`",
            "(concept :pet/name :the domain.name/name :as text)",
        ),
        (
            "(concept :pet/name :the pet/name :as text)",
            "a dotted domain and a name, `demo.grocery/done`",
            "(concept :pet/name :the demo.pet/name :as text)",
        ),
        // A variable that no condition has, which has no several values.
        (
            "(rule (deduce (?p :person/label ?m)) (?p :person/name ?n))",
            "?m is bound by nothing the rule's premises say",
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n))",
        ),
        // The same words among the conditions of a rule.
        (
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n) (not (?p :person/age _)))",
            "nothing defines `not`: what must not hold stands in `unless`",
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n) (unless (?p :person/age _)))",
        ),
        (
            "(rule (deduce (?p :person/label ?n))
               (and (?p :person/name ?n) (?p :person/age _)))",
            "nothing defines `and`: conditions stand one after another",
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n) (?p :person/age _))",
        ),
        (
            "(rule (deduce (?p :person/label ?n))
               (?p :person/name ?n) (?p :person/age ?a) (> ?a 18))",
            "nothing defines `>`: it stands between what it compares, `(?a > 18)`",
            "(rule (deduce (?p :person/label ?n))
               (?p :person/name ?n) (?p :person/age ?a) (?a > 18))",
        ),
        (
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n) (unles (?p :person/age _)))",
            "nothing defines `unles`: did you mean `unless`?",
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n) (unless (?p :person/age _)))",
        ),
        (
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n) (alice :person/age _))",
            "a fact begins with its entity, `person:alice`",
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n) (person:alice :person/age _))",
        ),
        (
            "(rule (deduce (?p person/label ?n)) (?p :person/name ?n))",
            "`person/label` is no relation: one is written with a colon, `:person/label`",
            "(rule (deduce (?p :person/label ?n)) (?p :person/name ?n))",
        ),
        (
            "(def :pet/name text)",
            "nothing defines `def`: a relation is declared by `concept`",
            "(concept :pet/name :the app.pet/name :as text)",
        ),
    ];
    for (text, says, write) in cases {
        let refused = said(text)?;
        let [message] = refused.as_slice() else {
            anyhow::bail!("{text}: {refused:?}");
        };
        assert!(message.contains(says), "{text}: {message}");
        assert_eq!(said(write)?, Vec::<String>::new(), "{write}");
    }
    Ok(())
}
