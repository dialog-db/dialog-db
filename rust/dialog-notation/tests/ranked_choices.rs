//! A choice ranks its cases in the order they are written, `#[:low :mid :high]`
//! from the least to the greatest: `max`, `min`, `<`, `<=`, `>`, `>=` and a list
//! all go by it. A concept stores the order, and a rule keeps the one it was
//! applied with. Where no order is known, or two are, what ranks is refused.

// One writer commits at a time here, so no commit loses its branch's race.
#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_corpus::{Changes, Composite, Statement as _, Value};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{
    Analyzer, Declaration, Diagnostic, Error, Meta, Step, StoredClaim, apply, check_on,
};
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

/// Three things, whose cases the alphabet would order otherwise.
const FACTS: &str = "(concept :g/name :the mx.g/name :as text)
    (concept :t/of :the mx.t/of :as entity)
    (concept :t/name :the mx.t/name :as text)
    (concept :t/goal :the mx.t/goal :as #[:low :mid :high])
    (concept :t/few :the mx.t/few :as #[:mid :high])
    (concept :t/back :the mx.t/back :as #[:high :mid :low])
    (concept :o/name :the mx.o/name :as text)
    (concept :o/list :the mx.o/list :as any)
    (concept :o/best :the mx.o/best :as {:level #[:low :mid :high] :name text})
    (assert (g:1 :g/name \"all\"))
    (assert (t:a :t/of g:1 :t/name \"a\" :t/level :high :t/goal :high :t/few :high :t/back :low :t/any :high))
    (assert (t:b :t/of g:1 :t/name \"b\" :t/level :mid :t/goal :high :t/few :mid :t/any zebra:))
    (assert (t:c :t/of g:1 :t/name \"c\" :t/level :low :t/goal :low :t/any :low))";

/// The rows of `text`, sorted.
async fn rows(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let mut rows = notebook
        .submit(text)
        .await
        .map_err(|error| anyhow!("{text}: {error}"))?
        .0;
    rows.sort();
    Ok(rows)
}

/// The one refusal of `text`.
async fn refusal(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(rows) => panic!("{text} is taken: {rows:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(error) => panic!("{text}: {error}"),
        },
    }
}

/// Every way a select ranks goes by the order written.
#[dialog_common::test]
async fn it_ranks_a_choice_in_a_select_by_the_order_written() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    for (select, expected) in [
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (?s > :mid))",
            "[\"a\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (?s >= :mid))",
            "[\"a\"] [\"b\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (?s < :mid))",
            "[\"c\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (?s <= :mid))",
            "[\"b\"] [\"c\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (:mid < ?s))",
            "[\"a\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (unless (?s >= :mid)))",
            "[\"c\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (?t :t/goal ?g) (?s < ?g))",
            "[\"b\"]",
        ),
        // So where one fact reads several relations.
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n :t/level ?s) (?s > :mid))",
            "[\"a\"]",
        ),
        // Cases written where the value is read, whose concept lists them or
        // none.
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level (#[:mid :high] ?s)) (?s > :mid))",
            "[\"a\"]",
        ),
        (
            "(query (deduce (my:row :my/row* {:m (max ?s)})) (?t :t/level (#[:low :mid] ?s)))",
            "{:m :mid}",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/any (#[:low :high] ?s)) (?s > :low))",
            "[\"a\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/any (#[:high :low] ?s)) (?s > :high))",
            "[\"c\"]",
        ),
        // A choice of some of the cases ranks as the whole one does.
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (?t :t/few ?g) (?s >= ?g))",
            "[\"a\"] [\"b\"]",
        ),
        // What is no case is not above one.
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/any ?e) (?t :t/level ?s) (?e >= ?s))",
            "[\"a\"] [\"c\"]",
        ),
        (
            "(query (deduce (my:row :my/row* {:m (max ?s)})) (?t :t/level ?s))",
            "{:m :high}",
        ),
        (
            "(query (deduce (my:row :my/row* {:m (min ?s)})) (?t :t/level ?s))",
            "{:m :low}",
        ),
        (
            "(query (deduce (my:row :my/row* [?m])) (?t :t/level ?s) (?m = (max ?s)))",
            "[:high]",
        ),
        (
            "(query (deduce (my:row :my/row* [?m])) (?t :t/level ?s) (?t :t/name ?n) (?m = (min ?n :by ?s)))",
            "[\"c\"]",
        ),
        (
            "(query (deduce (my:row :my/row* {:l (max ?s)})) (t:a :t/level* ?s))",
            "{:l :high}",
        ),
        (
            "(query (deduce (my:row :my/row* [... (list ?n :by ?s)])) (?t :t/name ?n) (?t :t/level ?s))",
            "[\"c\" \"b\" \"a\"]",
        ),
        // One for each thing, as in the order of a number, two of one case too.
        (
            "(query (deduce (my:row :my/row* [... (list ?g :by ?g)])) (?t :t/goal ?g))",
            "[:low :high :high]",
        ),
        // One that may have no value is none of the cases refused.
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/few (option ?s)) (unless (?s > :mid)))",
            "[\"b\"] [\"c\"]",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/few (option ?s)) (unless (:high <= ?s)))",
            "[\"b\"] [\"c\"]",
        ),
    ] {
        let found = rows(&mut notebook, select).await?.join(" ");
        assert_eq!(found, expected, "{select}");
    }
    Ok(())
}

/// The rules that rank, each with what it answers.
const RULES: [(&str, &str, &str); 11] = [
    (
        "(rule (deduce (?t :o/name ?n)) (?t :t/name ?n) (?t :t/level ?s) (?s > :mid))",
        "(query (deduce (my:row :my/row* [?n])) (?t :o/name ?n))",
        "[\"a\"]",
    ),
    (
        "(rule (deduce (?t :o/name ?n)) (?t :t/name ?n) (?t :t/level ?s) (unless (?s > :low)))",
        "(query (deduce (my:row :my/row* [?n])) (?t :o/name ?n))",
        "[\"c\"]",
    ),
    (
        "(rule (deduce (?g :o/any (max ?s))) (?t :t/of ?g) (?t :t/few ?s))",
        "(?g :o/any ?s)",
        "(g:1 :o/any :high)",
    ),
    (
        "(rule (deduce (?t :o/name ?n)) (?t :t/name ?n :t/level ?s) (?s > :mid))",
        "(query (deduce (my:row :my/row* [?n])) (?t :o/name ?n))",
        "[\"a\"]",
    ),
    (
        "(rule (deduce (?t :o/name ?n)) (?t :t/name ?n) (?t :t/any (#[:low :high] ?s)) (?s > :low))",
        "(query (deduce (my:row :my/row* [?n])) (?t :o/name ?n))",
        "[\"a\"]",
    ),
    (
        "(rule (deduce (?g :o/any ?m)) (?t :t/of ?g) (?t :t/level ?s) (?m = (min ?s)))",
        "(?g :o/any ?s)",
        "(g:1 :o/any :low)",
    ),
    (
        "(rule (deduce (?g :o/any ?m)) (?g :g/name _) (?t :t/of ?g) (?t :t/level ?s) (?m = (max ?s)) (?m > :mid))",
        "(?g :o/any ?s)",
        "(g:1 :o/any :high)",
    ),
    (
        "(rule (deduce (?g :o/best (min {:level ?s :name ?n} :by ?s))) (?t :t/of ?g) (?t :t/level ?s) (?t :t/name ?n))",
        "(?g :o/best ?b)",
        "(g:1 :o/best {:level :low :name \"c\"})",
    ),
    (
        "(rule (deduce (?g :o/best (max {:level :low :name ?n} :by ?s))) (?t :t/of ?g) (?t :t/level ?s) (?t :t/name ?n))",
        "(?g :o/best ?b)",
        "(g:1 :o/best {:level :low :name \"a\"})",
    ),
    (
        "(rule (deduce (?g :o/list (list ?n :by ?s))) (?g :g/name _) (?t :t/of ?g) (?t :t/level ?s) (?t :t/name ?n))",
        "(query (deduce (my:row :my/row* [?l])) (?g :o/list ?l))",
        "[[\"c\" \"b\" \"a\"]]",
    ),
    (
        "(rule (?t :t/name ?n) (?t :t/level ?s) (?s > :mid) (unless (?t :o/name ?n)) (assert (?t :o/name ?n)))",
        "(query (deduce (my:row :my/row* [?n])) (?t :o/name ?n))",
        "[\"a\"]",
    ),
];

/// A rule ranks by the order written, and is shown as its author wrote it: in
/// the space it was applied in, and in one that applies what was shown.
#[dialog_common::test]
async fn it_ranks_in_a_rule_and_shows_the_rule_as_written() -> Result<()> {
    for (rule, select, expected) in RULES {
        let mut shown = vec![rule.to_string()];
        for _ in 0..2 {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook.submit(FACTS).await?;
            notebook.submit(&shown[shown.len() - 1]).await?;
            // A rule that writes runs with the commit after the one it came in.
            notebook.submit("(assert (t:a :t/level :high))").await?;
            notebook.submit("(assert (t:a :t/size 1))").await?;
            assert_eq!(
                rows(&mut notebook, select).await?.join(" "),
                expected,
                "{rule}"
            );
            let forms = rows(
                &mut notebook,
                "(query (deduce (my:row :my/row* [?f])) (?r :syntax ?f))",
            )
            .await?;
            let form = forms.iter().find(|form| form.starts_with("['(rule"));
            let form = form.ok_or_else(|| anyhow!("{rule} is not shown: {forms:?}"))?;
            shown.push(form["['".len()..form.len() - 1].to_string());
        }
        assert_eq!(shown[1], rule);
        assert_eq!(shown[2], rule);
    }
    Ok(())
}

/// What is ranked is stored as the place of the case, in words a definition had
/// before, and a rule that ranks nothing is stored under the name it had.
#[dialog_common::test]
fn it_stores_the_order_in_a_rule_that_ranks_and_in_no_other() -> Result<()> {
    let stored = |cases: &str, rule: &str| -> Result<(String, String)> {
        let claims = format!(
            "(concept :t/level :the mx.t/level :as {cases}) (concept :o/any :the mx.o/any :as any)"
        );
        let checked = check(&Analyzer::new()?, &format!("{claims} {rule}"));
        assert_eq!(checked.refusals().next(), None, "{rule}");
        match checked.steps() {
            [Step::Deduce(rule)] => Ok((
                rule.this().to_string(),
                dialog_notation::Syntax::try_from(&rule.rule.stored())?.to_string(),
            )),
            other => Err(anyhow!("{rule} is not one rule: {other:?}")),
        }
    };
    let (one, other) = ("#[:low :mid :high]", "#[:high :mid :low]");
    let plain = "(rule (deduce (?t :o/any ?s)) (?t :t/level ?s))";
    assert_eq!(stored(one, plain)?, stored(other, plain)?);
    let ranks = "(rule (deduce (?t :o/any ?s)) (?t :t/level ?s) (?s > :mid))";
    assert_ne!(stored(one, ranks)?.0, stored(other, ranks)?.0);
    let (_, body) = stored(one, ranks)?;
    assert!(body.contains("[[0 :low] [1 :mid] [2 :high]]"), "{body}");
    Ok(())
}

/// What can't be ranked is refused at the check, by what is wrong with it, and
/// nothing of it is kept.
#[dialog_common::test]
async fn it_refuses_what_has_no_place_in_the_order() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    for premises in ["(?s > :hgih)", "(:hgih <= ?s)", "(unless (?s > :hgih))"] {
        let select = format!("(query (deduce (my:row :my/row* [?t])) (?t :t/level ?s) {premises})");
        let refused = refusal(&mut notebook, &select).await;
        assert!(
            matches!(&refused, Error::NoCase(_, case, _) if case == ":hgih"),
            "{refused:?}"
        );
    }
    let apart =
        "(query (deduce (my:row :my/row* [?t])) (?t :t/level ?s) (?t :t/back ?b) (?s > ?b))";
    let refused = refusal(&mut notebook, apart).await;
    assert!(matches!(refused, Error::RankedApart(..)), "{refused:?}");
    for select in [
        "(query (deduce (my:row :my/row* {:n (count ?t) :m (max ?s)})) (?t :t/few (option ?s)))",
        "(query (deduce (my:row :my/row* [... (list ?t :by ?s)])) (?t :t/name _) (?t :t/few (option ?s)))",
    ] {
        let refused = refusal(&mut notebook, select).await;
        assert!(
            matches!(&refused, Error::Refused(said) if said.contains("may have no value")),
            "{refused:?}"
        );
    }
    // Cases written where the value is read, in another order than its
    // concept's or than beside another read: what ranks nothing takes them.
    let apart = "(?t :t/level (#[:high :mid] ?s))";
    for ranks in [
        format!("(query (deduce (my:row :my/row* [?t])) {apart} (?s > :mid))"),
        "(query (deduce (my:row :my/row* [?t])) (?t :t/name _ :t/level (#[:high :mid] ?s)) (?s > :mid))".to_string(),
        format!("(query (deduce (my:row :my/row* {{:m (max ?s)}})) {apart})"),
        format!("(query (deduce (my:row :my/row* [... (list ?t :by ?s)])) {apart})"),
        format!("(rule (deduce (?t :o/any ?s)) {apart} (?s > :mid))"),
        "(query (deduce (my:row :my/row* [?t])) (?t :t/any (#[:high :mid] ?s)) (?t :t/any (#[:mid :high] ?s)) (?s > :mid))"
            .into(),
    ] {
        let refused = refusal(&mut notebook, &ranks).await;
        assert!(
            matches!(&refused, Error::RankedApart(..)),
            "{ranks}: {refused:?}"
        );
    }
    let read = rows(
        &mut notebook,
        &format!("(query (deduce (my:row :my/row* [?t])) {apart})"),
    )
    .await?;
    assert_eq!(read, ["[t:a]", "[t:b]"]);
    // The place of a case gives no variable a value: one that nothing else
    // binds is refused, as a number is.
    for (unbound, why) in [
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (unless (?s > :low)))",
            "?s is in `unless` and no premise binds it",
        ),
        (
            "(query (deduce (my:row :my/row* [?n])) (?t :t/name ?n) (?t :t/level ?s) (unless (?s < ?g)))",
            "?g is in `unless` and no premise binds it",
        ),
        (
            "(rule (deduce (?t :t/goal (max ?slip))) (?t :t/level ?s))",
            "?slip is bound by nothing",
        ),
        (
            "(rule (deduce (?t :t/goal (min ?slip))) (?t :t/level ?s))",
            "?slip is bound by nothing",
        ),
    ] {
        let refused = refusal(&mut notebook, unbound).await;
        assert!(
            matches!(&refused, Error::Refused(said) if said.contains(why)),
            "{unbound}: {refused:?}"
        );
    }
    let two = "(query (deduce (my:row :my/row* [?t])) (?t :t/level ?s) (?t :t/few (option ?g)) (unless (?s > ?g)))";
    let refused = refusal(&mut notebook, two).await;
    assert!(matches!(refused, Error::Unsupported(_)), "{refused:?}");
    // A text has no order of its lines, so it can't say one concept twice in
    // two orders, by one name or by two.
    for name in [":n/one", ":n/two"] {
        let text = format!(
            "(concept :n/one :the mx.n/one :as #[:a :b]) (concept {name} :the mx.n/one :as #[:b :a])"
        );
        let refused = refusal(&mut notebook, &text).await;
        assert!(matches!(refused, Error::RankedApart(..)), "{refused:?}");
    }
    let held = rows(&mut notebook, "(?c :syntax ?f)").await?;
    assert!(!held.iter().any(|form| form.contains("n/one")), "{held:?}");
    Ok(())
}

const ONE: &str = "(concept :t/state :the mx.t/state :as #[:open :doing :done])";
const OTHER: &str = "(concept :t/state :the mx.t/state :as #[:done :doing :open])";
const GREATEST: &str = "(query (deduce (my:row :my/row* {:m (max ?s)})) (?t :t/state ?s))";

/// What the claim `text` is stored as.
fn stored(text: &str) -> Result<StoredClaim> {
    let checked = check(&Analyzer::new()?, text);
    assert_eq!(checked.refusals().next(), None, "{text}");
    match checked.declarations() {
        [Declaration::Claim(claim)] => Ok((*claim.stored).clone()),
        other => Err(anyhow!("{text} is not one claim: {other:?}")),
    }
}

/// `value` with its cases in a set, as a build before the first tag stored it.
fn in_a_set(value: &Value) -> Result<Value> {
    let Value::Composite(claim) = value else {
        return Err(anyhow!("no claim: {value:?}"));
    };
    let entries = claim.entries().map(|(key, held)| match held {
        Value::Composite(cases) => Ok((key, Value::Composite(Composite::set(cases.items())?))),
        held => Ok((key, held)),
    });
    let entries = entries.collect::<Result<Vec<_>>>()?;
    Ok(Value::Composite(Composite::map(entries)?))
}

/// A peer's claim `value` lands under both its places.
async fn arrives(notebook: &Notebook, claim: &StoredClaim, value: &Value) -> Result<()> {
    let mut changes = Changes::new();
    for of in ["t/state:", "mx.t/state:"] {
        let fact = Meta {
            the: "dialog.concept/value".parse()?,
            of: of.parse()?,
            is: value.clone(),
        };
        fact.assert(&mut changes);
    }
    assert!(claim.this.as_str().starts_with("concept:"));
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    Ok(())
}

/// What a text is answered that knows of the concepts only what the space holds.
async fn asked(notebook: &Notebook, text: &str) -> Result<Vec<String>> {
    Ok(said(notebook, text).await?.0)
}

/// [`asked`], with what is said of the text beside the answers.
async fn said(notebook: &Notebook, text: &str) -> Result<(Vec<String>, Vec<Diagnostic>)> {
    let mut analyzer = Analyzer::new()?;
    let (branch, operator) = (&notebook.branch, &notebook.operator);
    let checked = check_on(&analyzer, branch, text, operator).await?;
    let applied = apply(&mut analyzer, branch, &checked, operator)
        .await
        .map_err(|error| anyhow!("{text}: {error}"))?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        let answered = form.answered.map_err(|error| anyhow!("{text}: {error}"))?;
        rows.extend(answered.iter().map(ToString::to_string));
    }
    rows.sort();
    Ok((rows, applied.diagnostics))
}

/// The concept a text declares is one whatever order it lists the cases in, and
/// its order is stored with it: a text that only uses it ranks by that.
#[dialog_common::test]
async fn it_stores_the_order_with_the_concept() -> Result<()> {
    let (one, other) = (stored(ONE)?, stored(OTHER)?);
    assert_eq!(one.this, other.this);
    assert_ne!(one.value, other.value);
    for (claim, greatest) in [
        (ONE, "(my:row :my/row* {:m :done})"),
        (OTHER, "(my:row :my/row* {:m :open})"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submitted(&format!(
                "{claim} (assert (t:1 :t/state :open)) (assert (t:2 :t/state :done))"
            ))
            .await?;
        assert_eq!(asked(&notebook, GREATEST).await?, [greatest]);
        let form = asked(
            &notebook,
            "(query (deduce (my:row :my/row* [?f])) (?c :syntax ?f))",
        )
        .await?;
        assert_eq!(form, [format!("(my:row :my/row* ['{claim}])")]);
    }
    Ok(())
}

/// A text that lists the cases in another order takes the place of the order
/// stored and says so; a rule applied before keeps its own until it is applied
/// again. The same text again writes nothing and says nothing.
#[dialog_common::test]
async fn it_keeps_the_order_written_last() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let rule = "(rule (deduce (?t :o/name \"late\")) (?t :t/state ?s) (?s > :doing))";
    let late = "(?t :o/name \"late\")";
    notebook
        .submitted(&format!(
            "{ONE} (concept :o/name :the mx.o/name :as text) {rule}
             (assert (t:1 :t/state :open)) (assert (t:2 :t/state :done))"
        ))
        .await?;
    assert_eq!(asked(&notebook, late).await?, ["(t:2 :o/name \"late\")"]);

    let (_, told) = said(&notebook, OTHER).await?;
    assert!(
        matches!(told.as_slice(), [warned] if warned.refusal.is_none()
            && warned.message.contains("#[:done :doing :open] where it had #[:open :doing :done]")),
        "{told:?}"
    );
    assert_eq!(
        asked(&notebook, GREATEST).await?,
        ["(my:row :my/row* {:m :open})"]
    );
    assert_eq!(asked(&notebook, late).await?, ["(t:2 :o/name \"late\")"]);

    let revision = notebook.branch.revision();
    let (_, told) = said(&notebook, OTHER).await?;
    assert!(told.is_empty(), "{told:?}");
    assert_eq!(notebook.branch.revision(), revision);

    asked(&notebook, rule).await?;
    let mut late = asked(&notebook, late).await?;
    late.sort();
    assert_eq!(late, ["(t:1 :o/name \"late\")", "(t:2 :o/name \"late\")"]);
    Ok(())
}

/// Two orders that two replicas wrote, and a set, which an earlier build stored,
/// are no order: a text that ranks by them is refused on every replica, whatever
/// came first, everything else is read as before, and the next text that
/// declares the concept settles it.
#[dialog_common::test]
async fn it_ranks_by_no_order_where_a_space_holds_two_or_none() -> Result<()> {
    let (one, other) = (stored(ONE)?, stored(OTHER)?);
    let set = in_a_set(&one.value)?;
    assert_eq!(in_a_set(&other.value)?, set);
    for held in [
        vec![set.clone()],
        vec![one.value.clone(), other.value.clone()],
        vec![other.value.clone(), one.value.clone()],
        vec![other.value.clone(), set.clone(), one.value.clone()],
    ] {
        let notebook = Notebook::open().await?;
        for value in &held {
            arrives(&notebook, &one, value).await?;
        }
        asked(
            &notebook,
            "(assert (t:1 :t/state :open)) (assert (t:2 :t/state :done))",
        )
        .await?;
        let mut read = asked(&notebook, "(?t :t/state ?s)").await?;
        read.sort();
        assert_eq!(read, ["(t:1 :t/state :open)", "(t:2 :t/state :done)"]);
        for select in [
            GREATEST,
            "(query (deduce (my:row :my/row* [?t])) (?t :t/state ?s) (?s > :doing))",
            "(query (deduce (my:row :my/row* [... (list ?t :by ?s)])) (?t :t/state ?s))",
        ] {
            let fresh = Analyzer::new()?;
            let checked = check_on(&fresh, &notebook.branch, select, &notebook.operator).await?;
            let refused: Vec<_> = checked.refusals().map(|it| it.refusal.clone()).collect();
            assert!(
                matches!(refused.as_slice(), [Some(Error::Unranked(..))]),
                "{select}: {refused:?}"
            );
            assert!(checked.steps().is_empty());
        }
        asked(&notebook, ONE).await?;
        assert_eq!(
            asked(&notebook, GREATEST).await?,
            ["(my:row :my/row* {:m :done})"]
        );
    }
    // A set beside an order says nothing against it.
    let notebook = Notebook::open().await?;
    arrives(&notebook, &one, &set).await?;
    arrives(&notebook, &one, &one.value).await?;
    asked(&notebook, "(assert (t:1 :t/state :open))").await?;
    asked(&notebook, "(assert (t:2 :t/state :done))").await?;
    assert_eq!(
        asked(&notebook, GREATEST).await?,
        ["(my:row :my/row* {:m :done})"]
    );
    Ok(())
}

/// A select kept current ranks as one asked once does.
#[dialog_common::test]
async fn it_keeps_a_ranked_select_current() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    notebook
        .submit("(rule (deduce (?g :o/case (max ?s))) (?t :t/of ?g) (?t :t/level ?s) (?s < :high))")
        .await?;
    let select = "(?g :o/case ?s)";
    let query = notebook.select(select)?;
    let mut standing = Live::from(&notebook.branch).standing(query)?;
    for (write, shown) in [
        ("(assert (t:1 :t/name \"new\"))", "mid"),
        ("(assert (t:b :t/level :low))", "low"),
        ("(assert (t:a :t/level :mid))", "mid"),
    ] {
        notebook.submit(write).await?;
        let expected = [format!("(g:1 :o/case :{shown})")];
        assert_eq!(rows(&mut notebook, select).await?, expected, "{write}");
        if let Some(rows) = standing.poll(&notebook.operator).await? {
            let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
            assert_eq!(rows, expected, "live: {write}");
        }
    }
    Ok(())
}

/// What has an order is elected as before: a number, an entity of no listing,
/// the one case of a listing, and a number beside a listing's case.
#[dialog_common::test]
fn it_takes_the_greatest_of_what_has_an_order() -> Result<()> {
    for form in [
        "(query (deduce (my:row :my/row* {:t ?t :n (max ?n)})) (?t :t/size* ?n))",
        "(query (deduce (my:row :my/row* {:t ?t :e (max ?e)})) (?t :t/any* ?e))",
        "(query (deduce (my:row :my/row* {:t ?t :p (max ?p)})) (?t :t/only* ?p))",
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

/// A number for each case, in a record of a starred relation, and one rule that
/// elects by the number. The first case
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
            let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
            assert_eq!(rows, expected, "live: {write}");
        }
    }
    Ok(())
}

/// A rule that elects among cases comes from a peer that claims them as
/// entities, which have the order of their names. It runs here as it does
/// there, where this replica claims a listing, and what else is read answers
/// as before; the same rule written here ranks by the listing.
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
    here.submit(
        "(concept :o/case :the mx.o/case :as #[:low :mid :high])
         (rule (deduce (?t :o/case (max ?p))) (?t :t/level* ?p))",
    )
    .await?;
    assert_eq!(
        here.submit("(?t :o/case ?p)").await?.0,
        ["(t:1 :o/case :high)"]
    );
    Ok(())
}
